package main

import (
	"fmt"
	"os"
	"time"
)

type Fetcher interface {
	// Fetch returns the body of URL and
	// a slice of URLs found on that page.
	Fetch(url string) (body string, urls []string, err error)
}

// Crawl uses fetcher to recursively crawl
// pages starting with url, to a maximum of depth.
func OldCrawl(url string, depth int, fetcher Fetcher) {
	// TODO: Fetch URLs in parallel.
	// TODO: Don't fetch the same URL twice.
	// This implementation doesn't do either:
	if depth <= 0 {
		return
	}
	body, urls, err := fetcher.Fetch(url)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return
	}
	fmt.Printf("found: %s %q\n", url, body)
	for _, u := range urls {
		OldCrawl(u, depth-1, fetcher)
	}
}

type Url struct {
	url   string
	depth int
}

func Crawl(url string, depth int, fetcher fakeFetcher) {
	numWorkers := 16
	todo := make(chan Url, numWorkers)
	done := make(chan []Url, numWorkers)
	seen := make(map[string]bool)

	worker := func() {
		for u := range todo {
			body, urls, err := fetcher.Fetch(u.url)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				done <- nil
				continue
			}
			fmt.Printf("found: %s %q\n", u.url, body)
			results := make([]Url, 0, len(urls))
			if u.depth <= 1 {
				done <- nil
				continue
			}
			for _, link := range urls {
				results = append(results, Url{link, u.depth - 1})
			}
			done <- results
		}
	}

	for range numWorkers {
		go worker()
	}

	todo <- Url{url, depth}
	seen[url] = true
	inProgress := 1
	queue := []Url{}

	for inProgress > 0 {
		newUrls := <-done
		inProgress--

		for _, u := range newUrls {
			if !seen[u.url] {
				seen[u.url] = true
				queue = append(queue, u)
			}
		}

		// add to 'todo' chan if not full, to avoid deadlock
		for len(todo) < numWorkers && len(queue) != 0 {
			len_ := len(queue)
			todo <- queue[len_-1]
			queue = queue[:len_-1]
			inProgress++
		}
	}

	close(todo)
}

// matlab brainrot
func toc(t time.Time) {
	fmt.Printf("took %s\n", time.Since(t))
}

func main() {
	t := time.Now()
	OldCrawl("https://golang.org/", 4, fetcher)
	toc(t)

	fmt.Println()

	t = time.Now()
	Crawl("https://golang.org/", 4, fetcher)
	toc(t)
}

// fakeFetcher is Fetcher that returns canned results.
type fakeFetcher map[string]*fakeResult

type fakeResult struct {
	body string
	urls []string
}

func (f fakeFetcher) Fetch(url string) (string, []string, error) {
	if res, ok := f[url]; ok {
		return res.body, res.urls, nil
	}

	time.Sleep(time.Millisecond * 100) // simulate long running process

	return "", nil, fmt.Errorf("not found: %s", url)
}

// Very good use of chatgpt
var fetcher = fakeFetcher{
	"https://golang.org/": &fakeResult{
		"The Go Programming Language",
		[]string{
			"https://golang.org/pkg/",
			"https://golang.org/cmd/",
			"https://golang.org/doc/",
			"https://golang.org/blog/",
			"https://golang.org/project/",
		},
	},
	"https://golang.org/pkg/": &fakeResult{
		"Packages",
		[]string{
			"https://golang.org/pkg/fmt/",
			"https://golang.org/pkg/os/",
			"https://golang.org/pkg/net/",
			"https://golang.org/pkg/time/",
		},
	},
	"https://golang.org/pkg/fmt/": &fakeResult{
		"fmt package",
		[]string{
			"https://golang.org/pkg/fmt/#Println",
			"https://golang.org/pkg/fmt/#Sprintf",
		},
	},
	"https://golang.org/pkg/os/": &fakeResult{
		"os package",
		[]string{
			"https://golang.org/pkg/os/#Open",
			"https://golang.org/pkg/os/#Create",
		},
	},
	"https://golang.org/pkg/net/": &fakeResult{
		"net package",
		[]string{
			"https://golang.org/pkg/net/http/",
			"https://golang.org/pkg/net/rpc/",
		},
	},
	"https://golang.org/pkg/time/": &fakeResult{
		"time package",
		[]string{
			"https://golang.org/pkg/time/#Now",
			"https://golang.org/pkg/time/#Sleep",
		},
	},
	"https://golang.org/cmd/": &fakeResult{
		"Command documentation",
		[]string{
			"https://golang.org/cmd/go/",
			"https://golang.org/cmd/gofmt/",
		},
	},
	"https://golang.org/cmd/go/": &fakeResult{
		"go command",
		[]string{
			"https://golang.org/cmd/go/#build",
			"https://golang.org/cmd/go/#mod",
		},
	},
	"https://golang.org/cmd/gofmt/": &fakeResult{
		"gofmt command",
		[]string{},
	},
	"https://golang.org/doc/": &fakeResult{
		"Documentation",
		[]string{
			"https://golang.org/doc/tutorial/",
			"https://golang.org/doc/effective_go.html",
			"https://golang.org/doc/go_faq.html",
		},
	},
	"https://golang.org/doc/tutorial/": &fakeResult{
		"Go Tutorial",
		[]string{
			"https://golang.org/doc/tutorial/create-module",
			"https://golang.org/doc/tutorial/call-module-code",
		},
	},
	"https://golang.org/blog/": &fakeResult{
		"Blog",
		[]string{
			"https://golang.org/blog/context",
			"https://golang.org/blog/defer-panic-recover",
			"https://golang.org/blog/error-handling-and-go",
		},
	},
	"https://golang.org/project/": &fakeResult{
		"Project overview",
		[]string{
			"https://golang.org/project/roadmap",
			"https://golang.org/project/community",
		},
	},
	"https://golang.org/project/roadmap": &fakeResult{
		"Go Roadmap",
		[]string{},
	},
	"https://golang.org/project/community": &fakeResult{
		"Go Community",
		[]string{},
	},
	"https://golang.org/blog/context": &fakeResult{
		"Context Blog",
		[]string{},
	},
	"https://golang.org/blog/defer-panic-recover": &fakeResult{
		"Defer Panic Recover Blog",
		[]string{},
	},
	"https://golang.org/blog/error-handling-and-go": &fakeResult{
		"Error Handling in Go Blog",
		[]string{},
	},
}
