package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"mini-db/store"
)

func TestHTTPKVEndpoints(t *testing.T) {
	srv := New(store.NewMemoryStore())
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Put a key (including hierarchical path)
	putReq, err := http.NewRequest(http.MethodPut, ts.URL+"/kv/app/name", bytes.NewBufferString(`{"value":"mini-db"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200", resp.StatusCode)
	}

	// 2. Get the key
	getResp, err := http.Get(ts.URL + "/kv/app/name")
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if err := json.NewDecoder(getResp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || got.Value != "mini-db" {
		t.Fatalf("GET = (%d, %+v), want (200, mini-db)", getResp.StatusCode, got)
	}

	// 3. Prefix list
	listResp, err := http.Get(ts.URL + "/kv/?prefix=app/")
	if err != nil {
		t.Fatal(err)
	}
	var listed struct {
		KVs map[string]string `json:"kvs"`
	}
	if err := json.NewDecoder(listResp.Body).Decode(&listed); err != nil {
		t.Fatal(err)
	}
	listResp.Body.Close()
	if listed.KVs["app/name"] != "mini-db" {
		t.Fatalf("Prefix list = %v, want app/name=mini-db", listed.KVs)
	}

	// 4. Delete the key
	delReq, err := http.NewRequest(http.MethodDelete, ts.URL+"/kv/app/name", nil)
	if err != nil {
		t.Fatal(err)
	}
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	var delBody struct {
		Deleted bool `json:"deleted"`
	}
	if err := json.NewDecoder(delResp.Body).Decode(&delBody); err != nil {
		t.Fatal(err)
	}
	delResp.Body.Close()
	if !delBody.Deleted {
		t.Fatalf("expected deleted=true")
	}

	// 5. Get after delete returns 404
	notFoundResp, err := http.Get(ts.URL + "/kv/app/name")
	if err != nil {
		t.Fatal(err)
	}
	notFoundResp.Body.Close()
	if notFoundResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after delete status = %d, want 404", notFoundResp.StatusCode)
	}
}
