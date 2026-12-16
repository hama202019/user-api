
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hrtsegv/incache"
)

const (
	cacheCapacity = 10_000
	cacheTTL      = 30 * time.Second
	serverAddr    = ":8080"
)

type User struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Email     string    `json:"email"`
	CreatedAt time.Time `json:"created_at"`
}

// Repository simulates a database.
// Replace this with PostgreSQL, MySQL, etc. in a real deployment.
type Repository struct {
	mu    sync.RWMutex
	users map[string]User
	reads atomic.Uint64
}

func NewRepository() *Repository {
	r := &Repository{
		users: make(map[string]User),
	}

	// Seed some example data.
	r.users["1"] = User{
		ID:        "1",
		Name:      "Alice",
		Email:     "alice@example.com",
		CreatedAt: time.Now(),
	}

	r.users["2"] = User{
		ID:        "2",
		Name:      "Bob",
		Email:     "bob@example.com",
		CreatedAt: time.Now(),
	}

	return r
}

func (r *Repository) GetUser(id string) (User, error) {
	r.reads.Add(1)

	// Simulate database latency.
	time.Sleep(100 * time.Millisecond)

	r.mu.RLock()
	defer r.mu.RUnlock()

	user, ok := r.users[id]
	if !ok {
		return User{}, errors.New("user not found")
	}

	return user, nil
}

func (r *Repository) CreateUser(user User) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.users[user.ID] = user
}

func (r *Repository) DatabaseReads() uint64 {
	return r.reads.Load()
}

// UserService contains the caching logic.
type UserService struct {
	repository *Repository
	cache      *incache.LRUCache[string, User]
}

func NewUserService(repository *Repository) *UserService {
	return &UserService{
		repository: repository,
		cache: incache.NewLRU[string, User](
			cacheCapacity,
		),
	}
}

// GetUser implements cache-aside with stampede protection.
func (s *UserService) GetUser(id string) (User, error) {
	return s.cache.GetOrSetWithTimeout(
		id,
		func() (User, error) {
			log.Printf("CACHE MISS: loading user %s", id)

			return s.repository.GetUser(id)
		},
		cacheTTL,
	)
}

// CreateUser writes to the repository and updates the cache.
func (s *UserService) CreateUser(user User) {
	s.repository.CreateUser(user)

	// Write-through cache update.
	s.cache.SetWithTimeout(user.ID, user, cacheTTL)
}

type API struct {
	service *UserService
	repo    *Repository
}

func NewAPI(service *UserService, repo *Repository) *API {
	return &API{
		service: service,
		repo:    repo,
	}
}

func (a *API) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /users/{id}", a.GetUser)
	mux.HandleFunc("POST /users", a.CreateUser)
	mux.HandleFunc("GET /stats", a.Stats)
	mux.HandleFunc("GET /health", a.Health)
}

func (a *API) GetUser(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	if id == "" {
		http.Error(w, "missing user ID", http.StatusBadRequest)
		return
	}

	user, err := a.service.GetUser(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	writeJSON(w, http.StatusOK, user)
}

func (a *API) CreateUser(w http.ResponseWriter, r *http.Request) {
	var user User

	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	if err := json.NewDecoder(r.Body).Decode(&user); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	if strings.TrimSpace(user.ID) == "" ||
		strings.TrimSpace(user.Name) == "" ||
		strings.TrimSpace(user.Email) == "" {
		http.Error(w, "id, name and email are required", http.StatusBadRequest)
		return
	}

	user.ID = strings.TrimSpace(user.ID)
	user.Name = strings.TrimSpace(user.Name)
	user.Email = strings.TrimSpace(user.Email)
	user.CreatedAt = time.Now()

	a.service.CreateUser(user)

	writeJSON(w, http.StatusCreated, user)
}

func (a *API) Stats(w http.ResponseWriter, r *http.Request) {
	stats := map[string]any{
		"cache_entries": a.service.cache.Count(),
		"cache_capacity": cacheCapacity,
		"cache_ttl":      cacheTTL.String(),
		"database_reads": a.repo.DatabaseReads(),
	}

	writeJSON(w, http.StatusOK, stats)
}

func (a *API) Health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status": "ok",
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("JSON encoding error: %v", err)
	}
}

func main() {
	repo := NewRepository()
	service := NewUserService(repo)
	api := NewAPI(service, repo)

	mux := http.NewServeMux()
	api.RegisterRoutes(mux)

	server := &http.Server{
		Addr:              serverAddr,
		Handler:           loggingMiddleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// Graceful shutdown.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	go func() {
		log.Printf("Server listening on %s", serverAddr)

		if err := server.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	<-ctx.Done()

	log.Println("Shutting down server...")

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Graceful shutdown error: %v", err)
	}

	log.Println("Server stopped")
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		next.ServeHTTP(w, r)

		log.Printf(
			"%s %s %s",
			r.Method,
			r.URL.Path,
			time.Since(start),
		)
	})
}

// Keep strconv imported for the optional ID-generation extension.
var _ = strconv.Itoa
