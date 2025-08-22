package server

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"path"

	"orders-service/internal/services/consumer"

	"github.com/gin-gonic/contrib/static"
	"github.com/gin-gonic/gin"
)

type Server struct {
	ctx         context.Context
	frontendDir string
	serverAddr  string
	procs       *consumer.Processing
	httpServer  *http.Server
}

// NewServer создает и настраивает HTTP сервер
func NewServer(ctx context.Context, frontendDir, serverAddr string, procs *consumer.Processing) *Server {
	if _, err := os.Stat(frontendDir); os.IsNotExist(err) {
		log.Fatalf("static directory not found: %s", frontendDir)
	}

	router := gin.Default()

	srv := &Server{
		ctx:         ctx,
		frontendDir: frontendDir,
		serverAddr:  serverAddr,
		procs:       procs,
	}

	httpServer := &http.Server{
		Addr:    serverAddr,
		Handler: router,
	}

	router.Use(static.Serve("/", static.LocalFile(frontendDir, true)))
	router.GET("get-order", srv.getOrder)
	router.NoRoute(srv.getIndex)

	srv.httpServer = httpServer
	return srv
}

// Run запускает HTTP сервер
func (s *Server) Run() error {
	log.Printf("starting HTTP server on %s\n", s.serverAddr)
	err := s.httpServer.ListenAndServe()
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("server error: %v\n", err)
		return err
	}

	log.Println("HTTP server stopped")
	return nil
}

// Shutdown останавливает HTTP сервер
func (s *Server) Shutdown() error {
	log.Println("Shutting down HTTP server...")
	return s.httpServer.Shutdown(s.ctx)
}

// getIndex возвращает главную страницу (index.html)
func (s *Server) getIndex(c *gin.Context) {
	c.File(path.Join(s.frontendDir, "index.html"))
}

// getOrder возвращает заказ по UID через HTTP API
func (s *Server) getOrder(c *gin.Context) {
	uid := c.Query("order-uid")
	if uid == "" {
		c.JSON(http.StatusNotFound, gin.H{"error": "order_uid not found or empty"})
		return
	}
	order, err := s.procs.GetOrderByID(uid)
	if order == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "order not found"})
		return
	}
	if err != nil {
		log.Println("get order by id error:", err)
		c.JSON(http.StatusNotFound, gin.H{"error": "order not found"})
		return
	}
	c.JSON(http.StatusOK, order)
}
