package main

import (
	"flag"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

var myMessenger *messenger

type item struct {
	text string
	next *item
}

type queue struct {
	mu        sync.Mutex
	itemAdded sync.Cond
	lastIn    *item
	nextOut   *item
}

func newQueue() *queue {
	q := queue{}
	q.itemAdded.L = &q.mu

	return &q
}

func (q *queue) Push(message string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	newItem := item{
		text: message,
	}

	if q.lastIn == nil {
		q.nextOut = &newItem
	} else {
		q.lastIn.next = &newItem
	}

	q.lastIn = &newItem
	q.itemAdded.Signal()
}

func (q *queue) popMessage() string {
	message := q.nextOut.text
	q.nextOut = q.nextOut.next

	if q.nextOut == nil {
		q.lastIn = nil
	}

	return message
}

func (q *queue) Pop() string {
	q.mu.Lock()
	defer q.mu.Unlock()

	for q.nextOut == nil {
		q.itemAdded.Wait()
	}

	return q.popMessage()
}

func (q *queue) PopWithTimeout(done chan struct{}) string {
	q.mu.Lock()
	defer q.mu.Unlock()

	for q.nextOut == nil {
		select {
		case <-done:
			q.itemAdded.Signal()
			return ""
		default:
			q.itemAdded.Wait()
		}
	}

	select {
	case <-done:
		q.itemAdded.Signal()
		return ""
	default:
		return q.popMessage()
	}
}

const initialNumOfQueues = 8

type messenger struct {
	mu    sync.Mutex
	names map[string]*queue
}

func newMessenger() *messenger {
	return &messenger{
		names: make(map[string]*queue, initialNumOfQueues),
	}
}

func (m *messenger) getQueue(queueName string) *queue {
	m.mu.Lock()

	q, ok := m.names[queueName]
	if !ok {
		q = newQueue()
		m.names[queueName] = q
	}

	m.mu.Unlock()

	return q
}

func getHandler(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")

	s := r.URL.Query().Get("timeout")
	if s == "" {
		message := myMessenger.getQueue(path).Pop()
		w.Write([]byte(message))
		return
	}

	timeout, err := strconv.Atoi(s)
	if err != nil {
		http.Error(w, "hint: put timeout=N seconds", http.StatusBadRequest)
		return
	}

	done := make(chan struct{})
	defer close(done)

	q := myMessenger.getQueue(path)
	ch := make(chan string)
	go func() {
		ch <- q.PopWithTimeout(done)
		close(ch)
	}()

	t := time.NewTimer(time.Duration(timeout) * time.Second)
	defer t.Stop()

	select {
	case message := <-ch:
		w.Write([]byte(message))
	case <-t.C:
		http.Error(w, "no new messages during timeout", http.StatusNotFound)
	}

}

func putHandler(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")

	message := r.URL.Query().Get("v")
	if message == "" {
		http.Error(w, "hint: put parameter v=message in url", http.StatusBadRequest)
		return
	}

	myMessenger.getQueue(path).Push(message)

	w.WriteHeader(http.StatusOK)
}

func main() {
	portNumber := flag.String("port", "80", "listen on port")
	flag.Parse()

	myMessenger = newMessenger()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			getHandler(w, r)
		case http.MethodPut:
			putHandler(w, r)
		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})

	log.Printf("Server starting on :%s", *portNumber)
	if err := http.ListenAndServe(":"+*portNumber, nil); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
