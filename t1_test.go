package kafka

import (
	"testing"

	"github.com/alrusov/misc"
)

//----------------------------------------------------------------------------------------------------------------------------//

func Test1(t *testing.T) {
	// TODO
}

//----------------------------------------------------------------------------------------------------------------------------//

func TestEventHandlerManipulation(t *testing.T) {
	f1 := func(c *Consumer, assigned bool, partitions TopicPartitions) {
	}

	f2 := func(c *Consumer, assigned bool, partitions TopicPartitions) {
	}

	c := &Consumer{}
	c.AddEventHandler(f1)
	if len(c.eventHandlers) != 1 {
		t.Fatalf("[1] len is %d, expected %d", len(c.eventHandlers), 1)
	}

	c.AddEventHandler(f2)
	if len(c.eventHandlers) != 2 {
		t.Fatalf("[2] len is %d, expected %d", len(c.eventHandlers), 2)
	}

	c.AddEventHandler(f1)
	if len(c.eventHandlers) != 2 {
		t.Fatalf("[3] len is %d, expected %d", len(c.eventHandlers), 2)
	}

	c.AddEventHandler(f2)
	if len(c.eventHandlers) != 2 {
		t.Fatalf("[4] len is %d, expected %d", len(c.eventHandlers), 2)
	}

	c.DelEventHandler(f1)
	if len(c.eventHandlers) != 1 {
		t.Fatalf("[5] len is %d, expected %d", len(c.eventHandlers), 1)
	}

	c.DelEventHandler(f2)
	if len(c.eventHandlers) != 0 {
		t.Fatalf("[6] len is %d, expected %d", len(c.eventHandlers), 0)
	}

}

//----------------------------------------------------------------------------------------------------------------------------//

func TestConfigMaps(t *testing.T) {
	c := &Config{
		Servers:        "k1:9092",
		User:           "u",
		Password:       "p",
		Group:          "g",
		AutoCommit:     true,
		Acks:           "1",
		Compression:    "lz4",
		MaxRequestSize: 1000,
	}

	p := *c.ProducerConfigMap(misc.InterfaceMap{"acks": "all", "transactional.id": "tx"})
	for k, v := range map[string]any{
		"bootstrap.servers": "k1:9092", "client.id": "u", "sasl.password": "p",
		"compression.type": "lz4", "message.max.bytes": 1000,
		"acks": "all", "transactional.id": "tx", // extra переопределяет и дополняет
	} {
		if p[k] != v {
			t.Errorf("producer %s = %v, expected %v", k, p[k], v)
		}
	}
	if _, exists := p["group.id"]; exists {
		t.Errorf("producer has group.id")
	}

	cm := *c.ConsumerConfigMap(misc.InterfaceMap{"enable.auto.commit": false, "isolation.level": "read_committed"})
	for k, v := range map[string]any{
		"bootstrap.servers": "k1:9092", "group.id": "g", "fetch.max.bytes": 1000,
		"enable.auto.commit": false, "isolation.level": "read_committed",
	} {
		if cm[k] != v {
			t.Errorf("consumer %s = %v, expected %v", k, cm[k], v)
		}
	}
	if _, exists := cm["compression.type"]; exists {
		t.Errorf("consumer has compression.type")
	}

	// Без extra - то же, что у makeConfigMap
	if len(*c.ProducerConfigMap(nil)) != len(*c.makeConfigMap(false, nil)) {
		t.Errorf("producer map without extra differs from makeConfigMap")
	}
}

//----------------------------------------------------------------------------------------------------------------------------//
