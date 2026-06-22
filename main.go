// main.go
package main

import (
	"context"
	"flag"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	MaxMessages  = 1000 // Максимальное кол-во сообщений в отдельной очереди
	MaxListeners = 1000 // Максимальное кол-во конкурирующих получателей
)

type Listener struct {
	done     chan struct{}
	listener chan string
}

func (l *Listener) Send(message string) bool {
	defer close(l.listener)
	select {
	case <-l.done:
		return false
	case l.listener <- message:
		return true
	}
}

func (l *Listener) Receive(ctx context.Context) (string, bool) {
	defer close(l.done)
	select {
	case <-ctx.Done():
		return "", false
	case message, ok := <-l.listener:
		return message, ok
	}
}

func NewListener() *Listener {
	return &Listener{
		done:     make(chan struct{}),
		listener: make(chan string),
	}
}

type Queue struct {
	messages  chan string
	listeners chan *Listener
}

func NewQueue() *Queue {
	q := &Queue{
		messages:  make(chan string, MaxMessages),
		listeners: make(chan *Listener, MaxListeners),
	}
	go q.loop()
	return q
}

func (q *Queue) loop() {
	// Получаем сообщение в порядке отправки
	for message := range q.messages {
		// Получаем слушателя в порядке регистрации
		for listener := range q.listeners {
			// Отправка сообщения, если слушатель отвалился по таймауту - не останавливаем цикл, пытаемся отправить следующему
			if listener.Send(message) {
				break
			}
		}
	}
}

func (q *Queue) GetMessage(ctx context.Context) (string, bool) {
	listener := NewListener()
	select {
	case <-ctx.Done():
		return "", false
	case q.listeners <- listener:
		return listener.Receive(ctx)
	}
}

func (q *Queue) PutMessage(message string) {
	q.messages <- message
}

type QueueMap struct {
	mu     sync.RWMutex
	queues map[string]*Queue
}

func NewQueueMap() *QueueMap {
	return &QueueMap{
		queues: make(map[string]*Queue),
	}
}

func (q *QueueMap) CreateQueue(key string) *Queue {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := NewQueue()
	q.queues[key] = queue
	return queue
}

func (q *QueueMap) GetQueue(key string) (*Queue, bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	queue, ok := q.queues[key]
	return queue, ok
}

type Handler struct {
	queueMap *QueueMap
}

func NewHandler(queueMap *QueueMap) *Handler {
	return &Handler{
		queueMap: queueMap,
	}
}

func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path[1:]
	ctx := r.Context()
	timeout, _ := strconv.Atoi(r.URL.Query().Get("timeout"))
	if timeout != 0 {
		ctx, _ = context.WithTimeout(r.Context(), time.Duration(timeout)*time.Second)
	}
	queue, ok := h.queueMap.GetQueue(key)
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	value, ok := queue.GetMessage(ctx)
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(value))
}

func (h *Handler) Put(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path[1:]
	value := r.URL.Query().Get("v")
	if value == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	queue, ok := h.queueMap.GetQueue(key)
	if !ok {
		queue = h.queueMap.CreateQueue(key)
	}
	queue.PutMessage(value)
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.Get(w, r)
	case http.MethodPut:
		h.Put(w, r)
	}
}

func main() {
	var port int
	flag.IntVar(&port, "port", 80, "HTTP Port")
	flag.Parse()
	server := http.Server{
		Addr:    ":" + strconv.Itoa(port),
		Handler: NewHandler(NewQueueMap()),
	}
	server.ListenAndServe()
}
