package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

const (
	slipstreamClientPath              = "./slipstream"
	backgroundHealthCheckWaitInterval = 10 * time.Second
	clientManagerLoopInterval         = 5 * time.Second
)

var (
	resolversFilePath = flag.String("resolver-file-path", "resolvers.txt", "path to file containing resolver addresses")
	maxActiveClients  = flag.Int("max-active-clients", 10, "maximum number of active proceses")
	domainAddress     = flag.String("domain", "", "server domain address")
)

type Orchestrator struct {
	muHealthy        sync.RWMutex
	healthyResolvers map[string]struct{}

	muActive      sync.RWMutex
	activeClients map[string]*Client
}

type Client struct {
	cmd  *exec.Cmd
	port string
}

func NewOrchestrator() *Orchestrator {
	return &Orchestrator{
		healthyResolvers: make(map[string]struct{}),
		activeClients:    make(map[string]*Client),
	}
}

func (o *Orchestrator) backgroundHealthCheck(allResolvers []string) {
	for {
		for _, dns := range allResolvers {
			if isHealthy(dns) {
				o.muHealthy.Lock()
				if _, ok := o.healthyResolvers[dns]; !ok {
					o.healthyResolvers[dns] = struct{}{}
				}
				o.muHealthy.Unlock()
			} else {
				o.muHealthy.Lock()
				if _, ok := o.healthyResolvers[dns]; ok {
					delete(o.healthyResolvers, dns)
				}
				o.muHealthy.Unlock()
			}
		}

		time.Sleep(backgroundHealthCheckWaitInterval)
	}
}

func (o *Orchestrator) clientManager() {
	for {
		o.clientManagerLoop()
	}
}

func (o *Orchestrator) clientManagerLoop() {
	o.muHealthy.Lock()
	o.muActive.Lock()

	healthyCount := len(o.healthyResolvers)
	activeCount := len(o.activeClients)

	for activeCount < *maxActiveClients && healthyCount > 0 {
	}

	o.muActive.RUnlock()
	o.muHealthy.RUnlock()

	time.Sleep(clientManagerLoopInterval)
}

func (o *Orchestrator) addClient(dns string) error {
	client, err := startClient(dns)
	if err != nil {
		return fmt.Errorf("error adding a client %w", err)
	}

	o.muActive.Lock()
	defer o.muActive.Unlock()
	o.activeClients[dns] = client

	return nil
}

func startClient(dns string) (*Client, error) {
	const domain = "t.aj75.ir"
	port, err := getPort()
	if err != nil {
		return nil, fmt.Errorf("error acquiring a port %w", err)
	}

	cmd := exec.Command(
		"./slipstream-client-linux-amd64",
		fmt.Sprintf("--resolver %s", dns),
		fmt.Sprintf("--domain %s", domain),
		fmt.Sprintf("--tcp-listen-port %s", port),
	)

	err = cmd.Start()
	if err != nil {
		return nil, fmt.Errorf("error starting the client %w", err)
	}

	return &Client{cmd, port}, nil
}

func getPort() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}

	defer l.Close()

	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		return "", err
	}

	return port, nil
}

func isHealthy(dns string) bool {
	return true
}

func main() {
	flag.Parse()

	allResolvers := parseResolvers(*resolversFilePath)
	orch := NewOrchestrator()

	go orch.backgroundHealthCheck(allResolvers)
	go orch.clientManager()

}

func parseResolvers(filePath string) []string {
	file, err := os.Open(filePath)
	if err != nil {
		log.Fatalf("error opening file %s", filePath)
	}

	var resolvers []string

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			resolvers = append(resolvers, line)
		}
	}
}
