package main

import (
	"encoding/json"
	eh "github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs/v2"
	"testing"
	"time"
)

func TestAzureIdentityAndPayload(t *testing.T) {
	c := azureConfig{ids: []string{"meter-a"}}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r := &eh.ReceivedEventData{EventData: eh.EventData{Body: []byte(`{"temperature":2.5,"enabled":false,"tp_hub_enqueued_at":"fake"}`)}, SystemProperties: map[string]any{"iothub-connection-device-id": "meter-a"}, EnqueuedTime: &now}
	id, m, e := parseAzure(c, r)
	if e != nil || id != "meter-a" || m["temperature"] != json.Number("2.5") || m["enabled"] != false || m["tp_hub_enqueued_at"] != "2026-01-01T00:00:00Z" {
		t.Fatalf("bad mapping %v %v", m, e)
	}
	r.SystemProperties = map[string]any{}
	r.Properties = map[string]any{"iothub-connection-device-id": "meter-a"}
	if _, _, e = parseAzure(c, r); e == nil {
		t.Fatal("application property spoof accepted")
	}
	r.SystemProperties = map[string]any{"iothub-connection-device-id": "other"}
	if _, _, e = parseAzure(c, r); e == nil {
		t.Fatal("foreign device accepted")
	}
}
func TestAzureCompatibleConnectionConfig(t *testing.T) {
	cfg := map[string]any{"connection_string": "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=service;SharedAccessKey=synthetic;EntityPath=hub", "event_hub_name": "hub", "consumer_group": "tp-dedicated", "device_ids": "meter-a"}
	c, e := config(cfg)
	if e != nil {
		t.Fatal(e)
	}
	client, e := eh.NewConsumerClientFromConnectionString(c.conn, c.constructorEntity, c.group, nil)
	if e != nil {
		t.Fatal("SDK compatible constructor failed")
	}
	_ = client
	cfg["connection_string"] = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=service;SharedAccessKey=synthetic"
	c, e = config(cfg)
	if e != nil || c.constructorEntity != "hub" {
		t.Fatal("missing constructor entity", e)
	}
	if _, e = eh.NewConsumerClientFromConnectionString(c.conn, c.constructorEntity, c.group, nil); e != nil {
		t.Fatal("SDK namespace constructor failed", e)
	}
	cfg["connection_string"] = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=service;SharedAccessKey=synthetic;EntityPath=hub"
	cfg["event_hub_name"] = "other"
	if _, e = config(cfg); e == nil {
		t.Fatal("entity path mismatch accepted")
	}
}
