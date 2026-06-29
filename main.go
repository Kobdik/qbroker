package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"time"
)

type reqGet struct {
	ctx context.Context
	key string
	out chan string
}

type reqPut struct {
	key string
	val string
	out chan struct{}
}

type qMap struct {
	sync.RWMutex                        // мьютекс для защиты доступа
	mapChan      map[string]chan string // именованные очереди (каналы)
	getChan      chan *reqGet           // канал обработки get-запросов
	putChan      chan *reqPut           // канал обработки put-запросов
}

const Q_MIN_CAP = 4     // минимальный начальный размер именованного канала
const READ_TIMEOUT = 60 // ограничение для задаваемых таймаутов в секундах

func (c *qMap) loopGet() { // последовательная обработка запросов get
	for req := range c.getChan {
		c.RLock()
		ch, ok := c.mapChan[req.key]
		c.RUnlock()
		if !ok { // не найдена очередь
			close(req.out) // просто закрываем ответный канал
			continue
		}
		select { // ждём появления данных в очереди
		case <-req.ctx.Done(): // по истечении timeout
			close(req.out) // просто закрываем ответный канал,
		case val := <-ch: // либо берём из очереди значение
			req.out <- val // и пишем в ответный канал
		}
	}
}

func (c *qMap) loopPut() { // последовательная обработка запросов put
	for req := range c.putChan {
		c.RLock()
		ch, ok := c.mapChan[req.key]
		c.RUnlock()
		if !ok { // создаём именованную очередь в виде канала
			ch = make(chan string, Q_MIN_CAP) // задаём начальный размер
			c.Lock()
			c.mapChan[req.key] = ch
			c.Unlock()
		}
		ch <- req.val                // ставим значение в очередь
		req.out <- struct{}{}        // уведомляем о постановке значения в очередь
		capacity := cap(ch)          // при заполнении канала на 3/4 следует удвоить ёмкость
		if 3*capacity <= 4*len(ch) { // с момента получения len(ch) до последующей блокировки мьютекса c.Lock()
			// loopGet могла уменьшить длину на 1, получить доступ к ch, взять из него значение, в любом случае,
			c.Lock()                              // в очереди остаётся не менее 3/4*Q_MIN_CAP-2 значений
			dbl := make(chan string, capacity<<1) // создаём новый канал (capacity*2)
			c.mapChan[req.key] = dbl              // новые запросы пойдут к новому каналу (очереди)
			c.Unlock()                            // если значение из ch ещё не взято, можно взять его теперь
			close(ch)                             // старый канал закрываем,
			for value := range ch {               // перемещаем оставшиеся значения,
				dbl <- value // копируя их в новый канал
			}
		}
	}
}

func main() {
	var (
		port int
		err  error
	)
	if len(os.Args) == 2 {
		port, err = strconv.Atoi(os.Args[1])
	}
	if port < 2000 || err != nil {
		port = 8080
		fmt.Println("Default 8080 port used.")
	}
	qm := &qMap{
		mapChan: make(map[string]chan string), // named queues
		getChan: make(chan *reqGet),           // для запросов Get
		putChan: make(chan *reqPut),           // для запросов Put
	}

	go qm.loopGet() // обработка get-запросов
	go qm.loopPut() // обработка put-запросов

	mux := http.NewServeMux()
	mux.Handle("/{qname}", http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			qname := r.PathValue("qname")
			if qname == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			params := r.URL.Query()
			switch r.Method {
			case http.MethodGet:
				var tm int = READ_TIMEOUT
				tms := params.Get("timeout")
				if tms != "" {
					tm, err = strconv.Atoi(tms)
				}
				if err != nil || tm < 0 || tm > READ_TIMEOUT {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				dur := time.Duration(tm * int(time.Second))
				ctx, cancel := context.WithTimeout(r.Context(), dur)
				defer cancel()
				req := &reqGet{
					ctx: ctx,               // контекст запроса с таймаутом
					key: qname,             // имя очереди
					out: make(chan string), // ответный канал
				}
				select {
				case <-ctx.Done(): // timeout истёк
					w.WriteHeader(http.StatusNotFound)
					return
				case qm.getChan <- req: // отправляем блокирующий запрос
					val, ok := <-req.out // получаем ответ
					if ok {
						w.Write([]byte(val))
						return
					} else {
						w.WriteHeader(http.StatusNotFound)
						return
					}
				}
			case http.MethodPut:
				val := params.Get("v")
				if val == "" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				req := &reqPut{
					key: qname,               // имя очереди
					val: val,                 // значение для записи
					out: make(chan struct{}), // ответный канал
				}
				qm.putChan <- req // отправляем блокирующий запрос
				<-req.out         // значение поставлено в очередь
				w.WriteHeader(http.StatusOK)
				return
			default:
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}))

	srv := &http.Server{
		Addr:         fmt.Sprintf("127.0.0.1:%d", port),
		Handler:      mux,
		ReadTimeout:  READ_TIMEOUT * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  180 * time.Second,
	}

	go func() {
		err = srv.ListenAndServe()
		if err != nil {
			fmt.Println(err.Error())
		}
	}()
	fmt.Printf("Server run on %s. Press Ctrl+C to shutdown.\n", srv.Addr)
	osch := make(chan os.Signal, 1)   // gracefully shutdowns when
	signal.Notify(osch, os.Interrupt) // quit via SIGINT (Ctrl+C)
	<-osch                            // block until quit
	close(qm.getChan)
	close(qm.putChan)
	err = srv.Shutdown(context.Background())
	if err != nil {
		fmt.Println("Server shutdown fault.")
		os.Exit(1)
	} else {
		fmt.Println("Server gracefully shutdown.")
		os.Exit(0)
	}
}
