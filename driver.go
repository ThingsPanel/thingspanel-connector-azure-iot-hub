package main

import (
	"context"
	"errors"
	"fmt"
	eventhub "github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs/v2"
	"regexp"
	"strings"
	"sync"
	"time"
)

var azureID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
var azureEntity = regexp.MustCompile(`^[A-Za-z0-9._-]{1,256}$`)

func Schema() map[string]any {
	return map[string]any{"type": "object", "required": []string{"source_id", "connection_string", "event_hub_name", "consumer_group", "device_ids"}, "properties": map[string]any{
		"connection_string": map[string]any{"type": "string", "format": "password", "title": "Built-in IoT Hub Event Hubs-compatible connection string (service Listen policy)"},
		"event_hub_name":    map[string]any{"type": "string", "title": "Built-in Event Hubs-compatible name"},
		"consumer_group":    map[string]any{"type": "string", "title": "Dedicated consumer group"},
		"device_ids":        map[string]any{"type": "string", "title": "Comma-separated exact authorized IoT Hub device IDs (max 32)"},
	}}
}

type azureConfig struct {
	conn, name, group, constructorEntity string
	ids                                  []string
}

func config(cfg map[string]any) (azureConfig, error) {
	var c azureConfig
	c.conn = value(cfg, "connection_string")
	c.name = value(cfg, "event_hub_name")
	c.group = value(cfg, "consumer_group")
	if !azureEntity.MatchString(c.name) || !(azureEntity.MatchString(c.group) || c.group == "$Default") {
		return c, errors.New("invalid compatible hub name or consumer group")
	}
	m := map[string]string{}
	for _, part := range strings.Split(c.conn, ";") {
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 || m[kv[0]] != "" {
			return c, errors.New("invalid connection string")
		}
		m[kv[0]] = kv[1]
	}
	ep, ok := m["Endpoint"]
	if !ok || !regexp.MustCompile(`^sb://[A-Za-z0-9.-]+\.servicebus\.(windows\.net|chinacloudapi\.cn|usgovcloudapi\.net)/$`).MatchString(ep) || m["SharedAccessKeyName"] == "" || m["SharedAccessKey"] == "" {
		return c, errors.New("expected compatible sb:// endpoint and service SAS credentials")
	}
	c.constructorEntity = c.name
	if x := m["EntityPath"]; x != "" {
		if x != c.name {
			return c, errors.New("EntityPath differs from event_hub_name")
		}
		c.constructorEntity = ""
	}
	var e error
	c.ids, e = normalizeIDList(value(cfg, "device_ids"), azureID.MatchString)
	return c, e
}
func configuredRemote(cfg map[string]any, id string) bool {
	xs, e := normalizeIDList(value(cfg, "device_ids"), azureID.MatchString)
	return e == nil && contains(xs, id)
}
func Discover(_ context.Context, cfg map[string]any) ([]Device, error) {
	c, e := config(cfg)
	if e != nil {
		return nil, e
	}
	return devices(c.ids, "Configured IoT Hub device ID; not IoT registry discovery"), nil
}
func parseAzure(c azureConfig, ev *eventhub.ReceivedEventData) (string, map[string]any, error) {
	if ev == nil {
		return "", nil, errors.New("missing event")
	}
	id, ok := ev.SystemProperties["iothub-connection-device-id"].(string)
	if !ok || !contains(c.ids, id) {
		return "", nil, errors.New("unauthorized or absent authenticated IoT Hub device system property")
	}
	d, e := readFlatJSON(ev.Body)
	if e != nil {
		return "", nil, e
	}
	if ev.EnqueuedTime != nil {
		d["tp_hub_enqueued_at"] = ev.EnqueuedTime.UTC().Format(time.RFC3339Nano)
	}
	addReceipt(d)
	return id, d, nil
}
func runSource(ctx context.Context, cfg map[string]any, emit func(string, map[string]any)) error {
	c, e := config(cfg)
	if e != nil {
		return e
	}
	cl, e := eventhub.NewConsumerClientFromConnectionString(c.conn, c.constructorEntity, c.group, nil)
	if e != nil {
		return errors.New("Azure compatible endpoint client initialization failed")
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = cl.Close(closeCtx)
	}()
	p, e := cl.GetEventHubProperties(ctx, nil)
	if e != nil {
		return errors.New("Azure compatible endpoint metadata query failed")
	}
	if len(p.PartitionIDs) == 0 || len(p.PartitionIDs) > 32 {
		return errors.New("expected 1-32 endpoint partitions")
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	out := make(chan error, len(p.PartitionIDs))
	var wg sync.WaitGroup
	for _, part := range p.PartitionIDs {
		wg.Add(1)
		go func(part string) { defer wg.Done(); out <- partition(run, cl, part, c, emit) }(part)
	}
	e = <-out
	cancel()
	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return e
}
func partition(ctx context.Context, cl *eventhub.ConsumerClient, part string, c azureConfig, emit func(string, map[string]any)) error {
	latest := true
	pc, e := cl.NewPartitionClient(part, &eventhub.PartitionClientOptions{StartPosition: eventhub.StartPosition{Latest: &latest}})
	if e != nil {
		return fmt.Errorf("Azure partition client initialization failed")
	}
	defer func() {
		cc, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = pc.Close(cc)
	}()
	for ctx.Err() == nil {
		read, cancel := context.WithTimeout(ctx, 15*time.Second)
		events, e := pc.ReceiveEvents(read, 16, nil)
		expired := read.Err() != nil
		cancel()
		for _, ev := range events {
			id, d, x := parseAzure(c, ev)
			if x == nil && ctx.Err() == nil {
				emit(id, d)
			}
		}
		if e != nil && !expired {
			return errors.New("Azure partition receive failed")
		}
	}
	return ctx.Err()
}
