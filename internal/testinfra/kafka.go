//go:build integration

package testinfra

import (
	"context"
	"fmt"
	"time"

	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// KafkaImage is the same image compose runs (DESIGN.md §17.7).
const KafkaImage = "apache/kafka:3.9.1"

// Kafka is a single-node KRaft broker for metering integration tests.
type Kafka struct {
	Brokers   []string
	container testcontainers.Container
}

// StartKafka starts a broker that advertises its mapped host port. The port is only known once the container runs, so
// the container waits for a file holding the advertised listener before it launches Kafka (the testcontainers Kafka
// module does the same, but only for Confluent images).
func StartKafka(ctx context.Context) (*Kafka, error) {
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        KafkaImage,
			ExposedPorts: []string{"9092/tcp"},
			Env: map[string]string{
				"KAFKA_NODE_ID":                                  "1",
				"KAFKA_PROCESS_ROLES":                            "broker,controller",
				"KAFKA_LISTENERS":                                "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093",
				"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
				"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
				"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
				"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
				"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
				"KAFKA_HEAP_OPTS":                                "-Xmx512m -Xms256m",
			},
			Entrypoint: []string{"sh", "-c"},
			Cmd: []string{`while [ ! -f /tmp/advertised ]; do sleep 0.1; done; ` +
				`export KAFKA_ADVERTISED_LISTENERS="$(cat /tmp/advertised)"; exec /etc/kafka/docker/run`},
		},
		Started: true,
	})
	k := &Kafka{container: c}
	if err != nil {
		return k, err
	}
	host, err := c.Host(ctx)
	if err != nil {
		return k, err
	}
	port, err := c.MappedPort(ctx, "9092/tcp")
	if err != nil {
		return k, err
	}
	broker := fmt.Sprintf("%s:%d", host, port.Num())
	if err := c.CopyToContainer(ctx, []byte("PLAINTEXT://"+broker), "/tmp/advertised", 0o644); err != nil {
		return k, err
	}
	if err := wait.ForLog("Kafka Server started").WithStartupTimeout(2*time.Minute).WaitUntilReady(ctx, c); err != nil {
		return k, err
	}
	k.Brokers = []string{broker}
	return k, nil
}

// Pause freezes the broker: connections stay open but nothing answers, like a hung or partitioned broker. Unlike a
// stop/start, it keeps the mapped port, so clients reconnect to the same address after Unpause.
func (k *Kafka) Pause(ctx context.Context) error {
	cli, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return err
	}
	defer cli.Close()
	_, err = cli.ContainerPause(ctx, k.container.GetContainerID(), client.ContainerPauseOptions{})
	return err
}

func (k *Kafka) Unpause(ctx context.Context) error {
	cli, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return err
	}
	defer cli.Close()
	_, err = cli.ContainerUnpause(ctx, k.container.GetContainerID(), client.ContainerUnpauseOptions{})
	return err
}

func (k *Kafka) Close() {
	if k != nil && k.container != nil {
		_ = testcontainers.TerminateContainer(k.container)
	}
}
