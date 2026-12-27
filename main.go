package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/file-uploaderr/file-verification-initiator/errmsg"
	"github.com/file-uploaderr/file-verification-initiator/fileobject"
	uploadstatepb "github.com/file-uploaderr/file-verification-initiator/protogen"
	"github.com/file-uploaderr/file-verification-initiator/temporalconn"
	"github.com/joho/godotenv"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
	"google.golang.org/protobuf/proto"
)

func die(msg string, args ...any) {
	// todo add log
	fmt.Fprintf(os.Stderr, msg+"\n", args...)
	os.Exit(1)
}

func maybeDie(err error, msg string, args ...any) {
	if err != nil {
		die(msg, args...)
	}
}

func main() {
	settings := extractEnv()

	// todo add log
	fmt.Println(settings.brokerURL, settings.topic, settings.consumerGroup, settings.schemaRegistryURL)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	schemaData, err := setupSchema(ctx, settings)
	if err != nil {
		die(err.Error(), errors.Unwrap(err))
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(settings.brokerURL, ",")...),
		kgo.ConsumerGroup(settings.consumerGroup),
		kgo.ConsumeTopics(settings.topic),
	)
	maybeDie(err, "unable to init kgo client: %v", err)
	defer cl.Close()

	temporalConn, err := temporalconn.SetupTemporalConnection()
	if err != nil {
		die(err.Error(), errors.Unwrap(err))
	}
	defer temporalConn.Client.Close()

	for {
		fetches := cl.PollFetches(ctx)
		if errors.Is(fetches.Err0(), context.Canceled) || ctx.Err() != nil {
			// todo add log
			fmt.Println("shutting down")
			return
		}
		fetches.EachError(func(t string, p int32, err error) {
			// todo add error handling
			fmt.Fprintf(os.Stderr, "fetch error topic %s partition %d: %v\n", t, p, err)
		})

		fetches.EachRecord(func(r *kgo.Record) {
			// todo handle idempotency
			msg := new(uploadstatepb.Envelope)
			if err := decode(ctx, schemaData.schemaClient, schemaData.serde, r.Value, msg); err != nil {
				// todo add error handling
				fmt.Fprintf(os.Stderr, "unable to decode record at %s[%d]@%d: %v\n",
					r.Topic, r.Partition, r.Offset, err)
				return
			}
			// todo add log
			fmt.Printf("Consumed %s[%d]@%d: %v\n", r.Topic, r.Partition, r.Offset, msg)

			// todo fix=> what if int64 cannot be converted to int, i.e. int64 has larger range that cannot fit in int
			fileID := strconv.Itoa(int(msg.After.Id))

			we, err := temporalConn.Client.ExecuteWorkflow(context.Background(), temporalConn.WorkflowOptionFn("multiUploadVerifyHash-"+fileID), "FileWorkflow", fileobject.NewFileObject(msg.After.StorageKey, msg.After.Id, msg.Before.Sha256))
			if err != nil {
				// todo add error handling
				fmt.Printf("Unable to execute workflow:%v", err)
			}
			// todo add log
			fmt.Println("Started workflow", "workflowID", we.GetID(), "RunID", we.GetRunID())
		})
	}
}

type schemaData struct {
	schemaClient *sr.Client
	serde        *sr.Serde
}

func setupSchema(ctx context.Context, settings consumerConfig) (schemaData, error) {
	schemaRClient, err := sr.NewClient(sr.URLs(settings.schemaRegistryURL))
	if err != nil {
		return schemaData{},
			errmsg.ErrMsg{
				Err:     err,
				Message: "unable to create schema registry client: %v",
			}
	}

	ss, err := schemaRClient.SchemaByVersion(ctx, settings.valueSubject, 4)
	if err != nil {
		return schemaData{}, errmsg.ErrMsg{
			Err:     err,
			Message: "unable to fetch protobuf schema: %v",
		}
	}
	// todo add log
	fmt.Printf("using schema subject %q version %d id %d\n", ss.Subject, ss.Version, ss.ID)

	var serde sr.Serde
	serde.Register(
		ss.ID,
		&uploadstatepb.Envelope{},
		sr.Index(0),
		sr.DecodeFn(unMarshalProtobuf),
	)

	return schemaData{
		schemaClient: schemaRClient,
		serde:        &serde,
	}, nil
}

type consumerConfig struct {
	brokerURL         string
	valueSubject      string
	topic             string
	consumerGroup     string
	schemaRegistryURL string
}

func extractEnv() consumerConfig {
	err := godotenv.Load()
	maybeDie(err, "No .env found, when using environment variables:%v", err)
	brokerURL := os.Getenv("BROKER_URL")
	valueSubject := os.Getenv("SUBJECTVALUE")
	topic := os.Getenv("TOPIC")
	consumerGroup := os.Getenv("CONSUMER_GROUP")
	schemaRegistryURL := os.Getenv("REGISTRY_URL")

	return consumerConfig{
		brokerURL:         brokerURL,
		valueSubject:      valueSubject,
		topic:             topic,
		consumerGroup:     consumerGroup,
		schemaRegistryURL: schemaRegistryURL,
	}
}

var unMarshalProtobuf = func(b []byte, v any) error { return proto.Unmarshal(b, v.(*uploadstatepb.Envelope)) }

func decode(ctx context.Context, reg *sr.Client, serde *sr.Serde, rawMessage []byte, targetMessageType *uploadstatepb.Envelope) error {
	err := serde.Decode(rawMessage, targetMessageType)
	if !errors.Is(err, sr.ErrNotRegistered) {
		return err
	}

	var h sr.ConfluentHeader
	id, _, err := h.DecodeID(rawMessage)
	if err != nil {
		return fmt.Errorf("bad header: %w", err)
	}

	s, err := reg.SchemaByID(ctx, id)
	if err != nil {
		return fmt.Errorf("schema id %d not in registry: %w", id, err)
	}
	// todo add log
	fmt.Printf("new schema id %d appeared:\n%s\n", id, s.Schema)

	serde.Register(
		id,
		&uploadstatepb.Envelope{},
		sr.DecodeFn(unMarshalProtobuf),
		sr.Index(0),
	)

	return serde.Decode(rawMessage, targetMessageType)
}
