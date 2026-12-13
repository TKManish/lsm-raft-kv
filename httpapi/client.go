package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/TKManish/lsm-raft-kv/replica"
	"github.com/TKManish/lsm-raft-kv/ring"
)

type Client struct {
	base  string
	shard string
	http  *http.Client
}

var sharedTransport = &http.Transport{
	MaxIdleConns:        1024,
	MaxIdleConnsPerHost: 512,
	IdleConnTimeout:     30 * time.Second,
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	return &Client{
		base: strings.TrimRight(baseURL, "/"),
		http: &http.Client{Timeout: timeout, Transport: sharedTransport},
	}
}

func (c *Client) ForShard(name string) *Client {
	copied := *c
	copied.shard = name
	return &copied
}

func (c *Client) Address() string {
	return c.base
}

func (c *Client) Execute(command replica.Command) (replica.Result, error) {
	escaped := url.PathEscape(string(command.Key))
	var request *http.Request
	var err error
	switch command.Kind {
	case replica.KindGet:
		request, err = http.NewRequest(http.MethodGet, c.base+"/kv/"+escaped, nil)
	case replica.KindPut:
		request, err = http.NewRequest(http.MethodPut, c.base+"/kv/"+escaped, bytes.NewReader(command.Value))
	case replica.KindDelete:
		request, err = http.NewRequest(http.MethodDelete, c.base+"/kv/"+escaped, nil)
	case replica.KindAppend:
		request, err = http.NewRequest(http.MethodPost, c.base+"/append/"+escaped, bytes.NewReader(command.Value))
	default:
		return replica.Result{}, replica.ErrCorrupt
	}
	if err != nil {
		return replica.Result{}, err
	}
	if c.shard != "" {
		request.Header.Set("X-Shard", c.shard)
	}
	request.Header.Set("X-Client-Id", strconv.FormatUint(command.Client, 10))
	request.Header.Set("X-Sequence", strconv.FormatUint(command.Sequence, 10))

	response, err := c.http.Do(request)
	if err != nil {
		return replica.Result{}, fmt.Errorf("httpapi: %w", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return replica.Result{}, fmt.Errorf("httpapi: %w", err)
	}

	switch response.StatusCode {
	case http.StatusOK:
		return replica.Result{Value: body, Found: true}, nil
	case http.StatusNoContent:
		return replica.Result{}, nil
	case http.StatusNotFound:
		return replica.Result{}, nil
	case http.StatusBadRequest:
		return replica.Result{}, replica.ErrBadKey
	case http.StatusGatewayTimeout:
		return replica.Result{}, replica.ErrTimeout
	case http.StatusServiceUnavailable:
		return replica.Result{}, replica.ErrNotLeader
	case http.StatusMisdirectedRequest:
		return replica.Result{}, replica.ErrWrongShard
	}
	return replica.Result{}, fmt.Errorf("httpapi: unexpected status %d: %s", response.StatusCode, strings.TrimSpace(string(body)))
}

func (c *Client) Status() (Status, error) {
	return c.StatusOf("")
}

func (c *Client) StatusOf(shard string) (Status, error) {
	address := c.base + "/status"
	if shard != "" {
		address += "?shard=" + url.QueryEscape(shard)
	}
	response, err := c.http.Get(address)
	if err != nil {
		return Status{}, err
	}
	defer response.Body.Close()
	var status Status
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		return Status{}, err
	}
	return status, nil
}

func NewRouter(addresses []string, shards int, client uint64, timeout, deadline time.Duration) (*replica.Router, error) {
	hash := ring.Standard(shards)
	groups := map[string][]replica.Server{}
	for _, name := range hash.Shards() {
		for _, address := range addresses {
			groups[name] = append(groups[name], NewClient(address, timeout).ForShard(name))
		}
	}
	return replica.NewRouter(hash, groups, client, deadline)
}
