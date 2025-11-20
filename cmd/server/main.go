package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jung-kurt/gofpdf"
)

type StorageLinks struct {
	Links    map[string]string `json:"links"`
	LinksNum int               `json:"links_num"`
}

var counter = initCounter()
var mu = sync.Mutex{}

func main() {
	ctxGo, cancelGo := context.WithCancel(context.Background())
	defer cancelGo()
	r := chi.NewRouter()

	r.Post("/linkspdf", PostPDF())
	r.Post("/links", PostCheck(ctxGo))

	srv := &http.Server{ //Stevie Ray Vaughan, лол
		Addr:    ":3000",
		Handler: r,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	<-stop
	fmt.Println("Stopping server")
	ctxShutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctxShutdown); err != nil {
		log.Fatalf("Server stopping failed: %v", err)
	}
	fmt.Println("Server stopped")

}

func initCounter() int64 {
	file, err := os.Open("results.jsonl")
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		log.Fatalf("Error opening file: %v", err)
	}
	defer file.Close()

	var max int64 = 0
	decoder := json.NewDecoder(file)
	for {
		var link StorageLinks
		if err := decoder.Decode(&link); err != nil {
			if err == io.EOF {
				break
			}
			continue
		}
		if int64(link.LinksNum) > max {
			max = int64(link.LinksNum)
		}
	}
	return max
}

func PostPDF() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Links []int `json:"links_list"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}
		if len(req.Links) == 0 {
			http.Error(w, "Request is empty", http.StatusBadRequest)
			return
		}

		file, err := os.Open("results.jsonl")
		if err != nil {
			http.Error(w, "Error opening file", http.StatusInternalServerError)
			return
		}
		defer file.Close()

		decoder := json.NewDecoder(file)
		foundAny := false

		pdf := gofpdf.New("P", "mm", "A4", "")
		pdf.AddPage()
		pdf.SetFont("Arial", "", 12)

		for {
			var link StorageLinks
			if err := decoder.Decode(&link); err != nil {
				if err == io.EOF {
					break
				}
				continue
			}

			for _, i := range req.Links {
				if link.LinksNum == i {
					foundAny = true
					pdf.Write(10, fmt.Sprintf("links_num #%d:\n", i))
					for url, status := range link.Links {
						pdf.Write(8, fmt.Sprintf("%s : %s\n", url, status))
					}
					pdf.Write(5, "\n")
				}
			}
		}

		if !foundAny {
			http.Error(w, "No matching links found", http.StatusNotFound)
			return
		}

		w.Header().Set("Content-Type", "application/pdf")
		w.Header().Set("Content-Disposition", "attachment; filename=\"report.pdf\"")
		pdf.Output(w)
	}
}

func PostCheck(ctx context.Context) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		wg := sync.WaitGroup{}
		var req struct {
			Links []string `json:"links"`
		}
		decoder := json.NewDecoder(r.Body)

		if err := decoder.Decode(&req); err != nil {
			http.Error(w, "Failed to decode links", http.StatusInternalServerError)
			return
		}

		defer r.Body.Close()

		batchNum := int(atomic.AddInt64(&counter, 1))
		resultCh := make(chan struct {
			url    string
			status string
		})

		for _, url := range req.Links {
			wg.Add(1)
			go func(u string) {
				defer wg.Done()
				select {
				case <-ctx.Done():
					return
				default:
					{
						req, _ := http.NewRequestWithContext(ctx, "HEAD", "https://"+u, nil)
						resp, err := http.DefaultClient.Do(req)
						if err != nil {
							fmt.Printf("Error during %s, server or network error %v\n", u, err)
							return
						}
						defer resp.Body.Close()

						if resp.StatusCode >= 400 {
							resultCh <- struct{ url, status string }{u, "unavailable"}
						} else {
							resultCh <- struct{ url, status string }{u, "available"}
						}
					}
				}

			}(url)
		}

		go func() {
			wg.Wait()
			close(resultCh)
		}()

		resultMap := make(map[string]string)
		for i := range resultCh {
			resultMap[i.url] = i.status
		}

		storage := StorageLinks{
			Links:    resultMap,
			LinksNum: batchNum,
		}

		mu.Lock()
		defer mu.Unlock()

		storageJson, _ := json.MarshalIndent(storage, "", " ")
		file, err := os.OpenFile("results.jsonl", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			http.Error(w, "Error opening file", http.StatusInternalServerError)
			return
		}
		defer file.Close()
		if _, err := file.Write(storageJson); err != nil {
			http.Error(w, "Error writing file", http.StatusInternalServerError)
			return
		}
		file.Write([]byte("\n"))
		w.WriteHeader(http.StatusCreated)
		return
	}
}
