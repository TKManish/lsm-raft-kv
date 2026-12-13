package httpapi

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/TKManish/lsm-raft-kv/replica"
	"github.com/TKManish/lsm-raft-kv/ring"
)

const maxBodySize = 1 << 20

type Status struct {
	Shard         string `json:"shard"`
	ID            int    `json:"id"`
	Role          string `json:"role"`
	Term          uint64 `json:"term"`
	Leader        int    `json:"leader"`
	LeaderAddress string `json:"leader_address"`
	LastIndex     uint64 `json:"last_index"`
	CommitIndex   uint64 `json:"commit_index"`
	Applied       uint64 `json:"applied"`
}

type handler struct {
	shards    *ring.Ring
	replicas  map[string]*replica.Replica
	first     string
	addresses []string
}

func NewHandler(shards *ring.Ring, replicas map[string]*replica.Replica, nodeAddresses []string) http.Handler {
	h := &handler{shards: shards, replicas: replicas, first: shards.Shards()[0], addresses: nodeAddresses}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /kv/{key}", h.put)
	mux.HandleFunc("GET /kv/{key}", h.get)
	mux.HandleFunc("DELETE /kv/{key}", h.remove)
	mux.HandleFunc("POST /append/{key}", h.appendTo)
	mux.HandleFunc("GET /status", h.status)
	return mux
}

func (h *handler) route(key string) (string, *replica.Replica) {
	name, ok := h.shards.Locate([]byte(key))
	if !ok {
		return "", nil
	}
	return name, h.replicas[name]
}

func (h *handler) leaderAddress(id int) string {
	if id >= 0 && id < len(h.addresses) {
		return h.addresses[id]
	}
	return ""
}

func identity(r *http.Request) (uint64, uint64) {
	client, errClient := strconv.ParseUint(r.Header.Get("X-Client-Id"), 10, 64)
	sequence, errSequence := strconv.ParseUint(r.Header.Get("X-Sequence"), 10, 64)
	if errClient != nil || errSequence != nil || sequence == 0 {
		var random [8]byte
		rand.Read(random[:])
		return binary.BigEndian.Uint64(random[:]), 1
	}
	return client, sequence
}

func (h *handler) run(w http.ResponseWriter, r *http.Request, kind replica.Kind, withBody bool) {
	var value []byte
	if withBody {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodySize))
		if err != nil {
			http.Error(w, "body too large or unreadable", http.StatusRequestEntityTooLarge)
			return
		}
		value = body
	}
	client, sequence := identity(r)
	name, owner := h.route(r.PathValue("key"))
	if owner == nil {
		http.Error(w, replica.ErrBadKey.Error(), http.StatusBadRequest)
		return
	}
	if claimed := r.Header.Get("X-Shard"); claimed != "" && claimed != name {
		http.Error(w, replica.ErrWrongShard.Error(), http.StatusMisdirectedRequest)
		return
	}
	result, err := owner.Execute(replica.Command{
		Kind:     kind,
		Client:   client,
		Sequence: sequence,
		Key:      []byte(r.PathValue("key")),
		Value:    value,
	})
	switch {
	case err == nil:
	case errors.Is(err, replica.ErrNotLeader), errors.Is(err, replica.ErrClosed):
		if address := h.leaderAddress(owner.Node().Status().Leader); address != "" {
			w.Header().Set("X-Leader", address)
		}
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	case errors.Is(err, replica.ErrTimeout):
		http.Error(w, err.Error(), http.StatusGatewayTimeout)
		return
	case errors.Is(err, replica.ErrBadKey):
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if kind == replica.KindGet {
		if !result.Found {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(result.Value)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) put(w http.ResponseWriter, r *http.Request) {
	h.run(w, r, replica.KindPut, true)
}

func (h *handler) get(w http.ResponseWriter, r *http.Request) {
	h.run(w, r, replica.KindGet, false)
}

func (h *handler) remove(w http.ResponseWriter, r *http.Request) {
	h.run(w, r, replica.KindDelete, false)
}

func (h *handler) appendTo(w http.ResponseWriter, r *http.Request) {
	h.run(w, r, replica.KindAppend, true)
}

func (h *handler) status(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("shard")
	if name == "" {
		name = h.first
	}
	owner, ok := h.replicas[name]
	if !ok {
		http.Error(w, "unknown shard", http.StatusNotFound)
		return
	}
	node := owner.Node().Status()
	answer := Status{
		Shard:         name,
		ID:            node.ID,
		Role:          node.Role.String(),
		Term:          node.Term,
		Leader:        node.Leader,
		LeaderAddress: h.leaderAddress(node.Leader),
		LastIndex:     node.LastIndex,
		CommitIndex:   node.CommitIndex,
		Applied:       node.Applied,
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(answer)
}
