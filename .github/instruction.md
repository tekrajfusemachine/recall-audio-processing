# GitHub Copilot Instructions: Go Fiber + PostgreSQL CRUD API

## Tech Stack
- **Language**: Go 1.21+
- **Framework**: github.com/gofiber/fiber/v2
- **Database**: PostgreSQL via github.com/jackc/pgx/v5
- **ORM**: gorm.io/gorm with gorm.io/driver/postgres
- **Testing**: github.com/stretchr/testify
- **Mocking**: github.com/stretchr/testify/mock
- **ENV**: github.com/joho/godotenv
- **Validation**: github.com/go-playground/validator/v10
- **Migration**: github.com/golang-migrate/migrate/v4
- **Linting**: golangci-lint
- **Swagger**: github.com/gofiber/swagger

---

## Project Structure

```
/cmd
  /server
    main.go                        # Entry point, wires all dependencies
/internal
  /config
    config.go                    # App and DB configuration from env
  /middleware
    error.go                     # Global error handler
    logger.go                    # Request logger
    auth.go                      # Auth/JWT middleware
  
  /dto
    user_dto.go                  # Request/Response DTOs with validation tags
  /services
   
  /api
    api.go              # Fiber HTTP
 

/tests
  /unit
  
  /integration
/mocks
 
.env
.env.example
.golangci.yml
```

---

## SOLID Design Principles

### Single Responsibility Principle (SRP)
- Each file/struct has exactly one responsibility.
- **Handlers**: parse HTTP request, call service, return response.
- **Services**: business logic only, no HTTP or DB concerns.
- **Repositories**: database operations only.

```go
// ✅ Good
func (h *UserHandler) Create(c fiber.Ctx) error {
    var req dto.CreateUserRequest
    if err := c.Bind().JSON(&req); err != nil {
        return fiber.NewError(fiber.StatusBadRequest, err.Error())
    }
    user, err := h.service.Create(c.Context(), req)
    if err != nil {
        return err
    }
    return c.Status(fiber.StatusCreated).JSON(user)
}

// ❌ Bad: DB logic inside handler
func (h *UserHandler) Create(c fiber.Ctx) error {
    db.Create(&user) // Never do this
}
```

### Open/Closed Principle (OCP)
- Use interfaces so new features extend, not modify, existing code.

```go
type UserRepository interface {
    Create(ctx context.Context, user *models.User) error
    FindByID(ctx context.Context, id uint) (*models.User, error)
    FindAll(ctx context.Context, p dto.Pagination) ([]*models.User, int64, error)
    Update(ctx context.Context, user *models.User) error
    Delete(ctx context.Context, id uint) error
}
```

### Liskov Substitution Principle (LSP)
- Any implementation of an interface must be fully substitutable.
- Never cast interfaces to concrete types in business logic.

### Interface Segregation Principle (ISP)
- Keep interfaces small and focused.

```go
// ✅ Good: Split reader/writer
type UserReader interface {
    FindByID(ctx context.Context, id uint) (*models.User, error)
    FindAll(ctx context.Context, p dto.Pagination) ([]*models.User, int64, error)
}

type UserWriter interface {
    Create(ctx context.Context, user *models.User) error
    Update(ctx context.Context, user *models.User) error
    Delete(ctx context.Context, id uint) error
}

type UserRepository interface {
    UserReader
    UserWriter
}
```

### Dependency Inversion Principle (DIP)
- Depend on abstractions, not concrete types.
- Inject all dependencies via constructors.

```go
// ✅ Good
type userService struct {
    repo repositories.UserRepository
}

func NewUserService(repo repositories.UserRepository) UserService {
    return &userService{repo: repo}
}

type UserHandler struct {
    service services.UserService
}

func NewUserHandler(service services.UserService) *UserHandler {
    return &UserHandler{service: service}
}
```

---

## Models

```go
// internal/models/user.go
package models

import "gorm.io/gorm"

type User struct {
    gorm.Model
    Name     string `gorm:"not null"`
    Email    string `gorm:"uniqueIndex;not null"`
    Password string `gorm:"not null"`
}
```

---

## DTOs

```go
// internal/dto/user_dto.go
package dto

type CreateUserRequest struct {
    Name     string `json:"name"     validate:"required,min=2,max=100"`
    Email    string `json:"email"    validate:"required,email"`
    Password string `json:"password" validate:"required,min=8"`
}

type UpdateUserRequest struct {
    Name  string `json:"name"  validate:"omitempty,min=2,max=100"`
    Email string `json:"email" validate:"omitempty,email"`
}

type UserResponse struct {
    ID    uint   `json:"id"`
    Name  string `json:"name"`
    Email string `json:"email"`
}

type Pagination struct {
    Page  int `query:"page"  validate:"min=1"`
    Limit int `query:"limit" validate:"min=1,max=100"`
}

type PaginatedResponse struct {
    Data  any   `json:"data"`
    Total int64 `json:"total"`
    Page  int   `json:"page"`
    Limit int   `json:"limit"`
}
```

---

## Repository Layer

```go
// internal/repositories/user_repository.go
package repositories

import (
    "context"
    "errors"
    "your-module/internal/dto"
    "your-module/internal/models"
    "gorm.io/gorm"
)

type userRepository struct {
    db *gorm.DB
}

func NewUserRepository(db *gorm.DB) UserRepository {
    return &userRepository{db: db}
}

func (r *userRepository) Create(ctx context.Context, user *models.User) error {
    return r.db.WithContext(ctx).Create(user).Error
}

func (r *userRepository) FindByID(ctx context.Context, id uint) (*models.User, error) {
    var user models.User
    err := r.db.WithContext(ctx).First(&user, id).Error
    if errors.Is(err, gorm.ErrRecordNotFound) {
        return nil, nil // caller handles 404
    }
    return &user, err
}

func (r *userRepository) FindAll(ctx context.Context, p dto.Pagination) ([]*models.User, int64, error) {
    var users []*models.User
    var count int64
    offset := (p.Page - 1) * p.Limit

    err := r.db.WithContext(ctx).Model(&models.User{}).
        Count(&count).
        Offset(offset).
        Limit(p.Limit).
        Find(&users).Error
    return users, count, err
}

func (r *userRepository) Update(ctx context.Context, user *models.User) error {
    return r.db.WithContext(ctx).Save(user).Error
}

func (r *userRepository) Delete(ctx context.Context, id uint) error {
    return r.db.WithContext(ctx).Delete(&models.User{}, id).Error
}
```

---

## Service Layer

```go
// internal/services/user_service.go
package services

import (
    "context"
    "your-module/internal/dto"
    "your-module/internal/models"
    "your-module/internal/repositories"
    "github.com/gofiber/fiber/v3"
    "golang.org/x/crypto/bcrypt"
)

type userService struct {
    repo repositories.UserRepository
}

func NewUserService(repo repositories.UserRepository) UserService {
    return &userService{repo: repo}
}

func (s *userService) Create(ctx context.Context, req dto.CreateUserRequest) (*dto.UserResponse, error) {
    hashed, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
    if err != nil {
        return nil, fiber.NewError(fiber.StatusInternalServerError, "failed to hash password")
    }
    user := &models.User{
        Name:     req.Name,
        Email:    req.Email,
        Password: string(hashed),
    }
    if err := s.repo.Create(ctx, user); err != nil {
        return nil, err
    }
    return mapToResponse(user), nil
}

func (s *userService) FindByID(ctx context.Context, id uint) (*dto.UserResponse, error) {
    user, err := s.repo.FindByID(ctx, id)
    if err != nil {
        return nil, err
    }
    if user == nil {
        return nil, fiber.NewError(fiber.StatusNotFound, "user not found")
    }
    return mapToResponse(user), nil
}

func mapToResponse(u *models.User) *dto.UserResponse {
    return &dto.UserResponse{ID: u.ID, Name: u.Name, Email: u.Email}
}
```

---

## Handler Layer

```go
// internal/handlers/user_handler.go
package handlers

import (
    "your-module/internal/dto"
    "your-module/internal/services"
    "github.com/gofiber/fiber/v3"
)

type UserHandler struct {
    service services.UserService
}

func NewUserHandler(service services.UserService) *UserHandler {
    return &UserHandler{service: service}
}

func (h *UserHandler) Create(c fiber.Ctx) error {
    var req dto.CreateUserRequest
    if err := c.Bind().JSON(&req); err != nil {
        return fiber.NewError(fiber.StatusBadRequest, err.Error())
    }
    user, err := h.service.Create(c.Context(), req)
    if err != nil {
        return err
    }
    return c.Status(fiber.StatusCreated).JSON(user)
}

func (h *UserHandler) GetAll(c fiber.Ctx) error {
    var p dto.Pagination
    if err := c.Bind().Query(&p); err != nil {
        return fiber.NewError(fiber.StatusBadRequest, err.Error())
    }
    if p.Page == 0 { p.Page = 1 }
    if p.Limit == 0 { p.Limit = 10 }
    users, total, err := h.service.FindAll(c.Context(), p)
    if err != nil {
        return err
    }
    return c.JSON(dto.PaginatedResponse{Data: users, Total: total, Page: p.Page, Limit: p.Limit})
}

func (h *UserHandler) GetByID(c fiber.Ctx) error {
    id, err := c.ParamsInt("id")
    if err != nil {
        return fiber.NewError(fiber.StatusBadRequest, "invalid id")
    }
    user, err := h.service.FindByID(c.Context(), uint(id))
    if err != nil {
        return err
    }
    return c.JSON(user)
}

func (h *UserHandler) Update(c fiber.Ctx) error {
    id, err := c.ParamsInt("id")
    if err != nil {
        return fiber.NewError(fiber.StatusBadRequest, "invalid id")
    }
    var req dto.UpdateUserRequest
    if err := c.Bind().JSON(&req); err != nil {
        return fiber.NewError(fiber.StatusBadRequest, err.Error())
    }
    user, err := h.service.Update(c.Context(), uint(id), req)
    if err != nil {
        return err
    }
    return c.JSON(user)
}

func (h *UserHandler) Delete(c fiber.Ctx) error {
    id, err := c.ParamsInt("id")
    if err != nil {
        return fiber.NewError(fiber.StatusBadRequest, "invalid id")
    }
    if err := h.service.Delete(c.Context(), uint(id)); err != nil {
        return err
    }
    return c.SendStatus(fiber.StatusNoContent)
}
```

---

## Routes

```go
// internal/routes/routes.go
package routes

import (
    "your-module/internal/handlers"
    "your-module/internal/middleware"
    "github.com/gofiber/fiber/v3"
)

func RegisterRoutes(app *fiber.App, userHandler *handlers.UserHandler) {
    api := app.Group("/api/v1")

    users := api.Group("/users")
    users.Post("/", userHandler.Create)
    users.Get("/", userHandler.GetAll)
    users.Get("/:id", userHandler.GetByID)
    users.Put("/:id", middleware.Auth(), userHandler.Update)
    users.Delete("/:id", middleware.Auth(), userHandler.Delete)
}
```

---

## Error Handling Middleware

```go
// internal/middleware/error.go
package middleware

import (
    "github.com/gofiber/fiber/v3"
)

func ErrorHandler(c fiber.Ctx, err error) error {
    code := fiber.StatusInternalServerError
    message := "internal server error"

    if e, ok := err.(*fiber.Error); ok {
        code = e.Code
        message = e.Message
    }

    return c.Status(code).JSON(fiber.Map{
        "error":  message,
        "status": code,
    })
}
```

---

## Testing Guidelines

### Rules
- Use `AAA` pattern: **Arrange**, **Act**, **Assert**.
- Use `t.Parallel()` in all unit tests.
- Use table-driven tests for multiple scenarios.
- Mock all external dependencies in unit tests.
- Use `testify/suite` for integration tests.
- Clean up test DB state in `TearDownTest`.
- Never use production DB for integration tests.

### Unit Test: Service Layer

```go
// tests/unit/user_service_test.go
package unit_test

import (
    "context"
    "errors"
    "testing"

    "your-module/internal/dto"
    "your-module/internal/models"
    "your-module/internal/services"
    "your-module/mocks"

    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/mock"
)

func TestUserService_Create(t *testing.T) {
    t.Parallel()

    tests := []struct {
        name      string
        req       dto.CreateUserRequest
        mockSetup func(*mocks.UserRepository)
        wantErr   bool
    }{
        {
            name: "success",
            req:  dto.CreateUserRequest{Name: "John", Email: "john@example.com", Password: "password123"},
            mockSetup: func(m *mocks.UserRepository) {
                m.On("Create", mock.Anything, mock.AnythingOfType("*models.User")).
                    Return(nil).
                    Run(func(args mock.Arguments) {
                        args.Get(1).(*models.User).ID = 1
                    })
            },
            wantErr: false,
        },
        {
            name: "repo error",
            req:  dto.CreateUserRequest{Name: "John", Email: "john@example.com", Password: "password123"},
            mockSetup: func(m *mocks.UserRepository) {
                m.On("Create", mock.Anything, mock.Anything).Return(errors.New("db error"))
            },
            wantErr: true,
        },
    }

    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            t.Parallel()
            mockRepo := new(mocks.UserRepository)
            tt.mockSetup(mockRepo)
            svc := services.NewUserService(mockRepo)

            result, err := svc.Create(context.Background(), tt.req)

            if tt.wantErr {
                assert.Error(t, err)
                assert.Nil(t, result)
            } else {
                assert.NoError(t, err)
                assert.NotNil(t, result)
                assert.Equal(t, tt.req.Name, result.Name)
            }
            mockRepo.AssertExpectations(t)
        })
    }
}
```

### Unit Test: Handler Layer

```go
// tests/unit/user_handler_test.go
package unit_test

import (
    "bytes"
    "encoding/json"
    "net/http/httptest"
    "testing"

    "your-module/internal/dto"
    "your-module/internal/handlers"
    "your-module/mocks"

    "github.com/gofiber/fiber/v3"
    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/mock"
)

func setupTestApp(h *handlers.UserHandler) *fiber.App {
    app := fiber.New()
    app.Post("/users", h.Create)
    app.Get("/users", h.GetAll)
    app.Get("/users/:id", h.GetByID)
    app.Put("/users/:id", h.Update)
    app.Delete("/users/:id", h.Delete)
    return app
}

func TestUserHandler_Create(t *testing.T) {
    t.Parallel()

    mockSvc := new(mocks.UserService)
    handler := handlers.NewUserHandler(mockSvc)
    app := setupTestApp(handler)

    reqBody := dto.CreateUserRequest{
        Name:     "John Doe",
        Email:    "john@example.com",
        Password: "password123",
    }
    body, _ := json.Marshal(reqBody)

    mockSvc.On("Create", mock.Anything, reqBody).
        Return(&dto.UserResponse{ID: 1, Name: "John Doe", Email: "john@example.com"}, nil)

    req := httptest.NewRequest("POST", "/users", bytes.NewReader(body))
    req.Header.Set("Content-Type", "application/json")

    resp, err := app.Test(req)

    assert.NoError(t, err)
    assert.Equal(t, fiber.StatusCreated, resp.StatusCode)
    mockSvc.AssertExpectations(t)
}
```

### Integration Test: Repository Layer

```go
// tests/integration/user_repository_test.go
package integration_test

import (
    "context"
    "testing"

    "your-module/internal/models"
    "your-module/internal/repositories"

    "github.com/stretchr/testify/assert"
    "github.com/stretchr/testify/suite"
    "gorm.io/gorm"
)

type UserRepoSuite struct {
    suite.Suite
    db   *gorm.DB
    repo repositories.UserRepository
}

func (s *UserRepoSuite) SetupSuite() {
    s.db = setupTestDB() // connect to test DB
    s.repo = repositories.NewUserRepository(s.db)
}

func (s *UserRepoSuite) TearDownTest() {
    s.db.Exec("TRUNCATE TABLE users RESTART IDENTITY CASCADE")
}

func (s *UserRepoSuite) TestCreate() {
    user := &models.User{Name: "Jane", Email: "jane@example.com", Password: "hashed"}
    err := s.repo.Create(context.Background(), user)
    assert.NoError(s.T(), err)
    assert.NotZero(s.T(), user.ID)
}

func (s *UserRepoSuite) TestFindByID_NotFound() {
    user, err := s.repo.FindByID(context.Background(), 9999)
    assert.NoError(s.T(), err)
    assert.Nil(s.T(), user)
}

func TestUserRepoSuite(t *testing.T) {
    suite.Run(t, new(UserRepoSuite))
}
```

---

## General Coding Rules

- Always pass `context.Context` as the first parameter in service/repository methods.
- Never use `panic` in production code; always return errors.
- Return `nil, nil` from repository when record is not found; handle 404 in the service layer.
- Never expose raw DB or internal errors to HTTP responses.
- Always validate request DTOs before processing.
- Use `gofmt` and `golangci-lint` before every commit.
- Name test functions as `Test<Layer>_<Method>_<Scenario>`.
- Write tests for: happy path, not found, validation error, and DB/service errors.
- Use `t.Parallel()` in all unit tests for speed.
- Generate mocks with `mockery` or write them manually under `/mocks`.