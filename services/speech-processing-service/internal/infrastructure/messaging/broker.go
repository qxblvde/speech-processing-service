package messaging

import (
	"context"
	"errors"
	"github.com/DictAI/Microservices/contracts/speech/delegation"
	"github.com/DictAI/Microservices/contracts/speech/workspacecleanup"
	"time"

	"github.com/nats-io/nats.go"
)

const JobsStream = "DICTAI_SPEECH_JOBS"
const EventsStream = "DICTAI_SPEECH_EVENTS"
const Consumer = "speech-workers-v2"

type Broker struct {
	JS                 nats.JetStreamContext
	Subscription       *nats.Subscription
	ResumeSubscription *nats.Subscription
	AckWait            time.Duration
}

// Provision is explicit startup configuration for the new subjects only. It
// refuses incompatible existing streams/consumers instead of mutating them.
func NewBroker(nc *nats.Conn, workers int, ackWait time.Duration) (*Broker, error) {
	if nc == nil || workers < 1 || workers > 16 || ackWait < time.Second {
		return nil, errors.New("invalid speech broker configuration")
	}
	js, err := nc.JetStream()
	if err != nil {
		return nil, err
	}
	for _, c := range []nats.StreamConfig{
		{Name: JobsStream, Subjects: []string{Requested}, Storage: nats.FileStorage, Retention: nats.LimitsPolicy, MaxAge: 7 * 24 * time.Hour, MaxBytes: 256 << 20, MaxMsgSize: MaxEnvelope, Discard: nats.DiscardNew, Duplicates: 2 * time.Minute, Replicas: 1},
		{Name: EventsStream, Subjects: []string{Ready, Failed}, Storage: nats.FileStorage, Retention: nats.LimitsPolicy, MaxAge: 7 * 24 * time.Hour, MaxBytes: 512 << 20, MaxMsgSize: MaxEnvelope, Discard: nats.DiscardNew, Duplicates: 2 * time.Minute, Replicas: 1},
	} {
		info, e := js.StreamInfo(c.Name)
		if errors.Is(e, nats.ErrStreamNotFound) {
			_, e = js.AddStream(&c)
		} else if e == nil {
			x := info.Config
			x.Subjects = workspacecleanup.BusinessSubjects(x.Subjects, c.Name)
			if x.Storage != c.Storage || x.Retention != c.Retention || x.MaxAge != c.MaxAge || x.MaxBytes != c.MaxBytes || x.MaxMsgSize != c.MaxMsgSize || x.Discard != c.Discard || x.Duplicates != c.Duplicates || x.Replicas != c.Replicas || len(x.Subjects) != len(c.Subjects) {
				return nil, errors.New("incompatible speech stream")
			}
			for i := range c.Subjects {
				if x.Subjects[i] != c.Subjects[i] {
					return nil, errors.New("incompatible speech subjects")
				}
			}
		}
		if e != nil {
			return nil, e
		}
	}
	config := nats.ConsumerConfig{Durable: Consumer, AckPolicy: nats.AckExplicitPolicy, AckWait: ackWait, MaxDeliver: -1, FilterSubject: Requested, MaxAckPending: workers, MaxRequestBatch: 1, MaxWaiting: workers * 2}
	info, e := js.ConsumerInfo(JobsStream, Consumer)
	if errors.Is(e, nats.ErrConsumerNotFound) {
		_, e = js.AddConsumer(JobsStream, &config)
	} else if e == nil {
		c := info.Config
		if c.AckPolicy != config.AckPolicy || c.AckWait != ackWait || c.MaxDeliver != -1 || c.FilterSubject != Requested || c.MaxAckPending != workers || c.MaxRequestBatch != config.MaxRequestBatch || c.MaxWaiting != config.MaxWaiting || c.DeliverSubject != "" {
			return nil, errors.New("incompatible speech consumer")
		}
	}
	if e != nil {
		return nil, e
	}
	sub, err := js.PullSubscribe(Requested, Consumer, nats.Bind(JobsStream, Consumer))
	if err != nil {
		return nil, err
	}
	resumeConfig := nats.StreamConfig{Name: "DICTAI_SPEECH_RESUMES", Subjects: []string{delegation.ResumeSubject}, Storage: nats.FileStorage, Retention: nats.LimitsPolicy, MaxAge: 7 * 24 * time.Hour, MaxBytes: 16 << 20, MaxMsgSize: MaxEnvelope, Discard: nats.DiscardNew, Replicas: 1}
	ri, e := js.StreamInfo(resumeConfig.Name)
	if errors.Is(e, nats.ErrStreamNotFound) {
		_, e = js.AddStream(&resumeConfig)
	} else if e == nil && (ri.Config.Storage != resumeConfig.Storage || len(workspacecleanup.BusinessSubjects(ri.Config.Subjects, resumeConfig.Name)) != 1 || ri.Config.Subjects[0] != delegation.ResumeSubject) {
		return nil, errors.New("incompatible resume stream")
	}
	if e != nil {
		return nil, e
	}
	resumeSub, e := js.PullSubscribe(delegation.ResumeSubject, "speech-resume-v1", nats.BindStream(resumeConfig.Name), nats.ManualAck(), nats.AckExplicit(), nats.AckWait(ackWait), nats.MaxAckPending(workers), nats.MaxDeliver(-1))
	if e != nil {
		return nil, e
	}
	for _, stream := range []string{JobsStream, EventsStream, resumeConfig.Name} {
		if e := workspacecleanup.EnsureBarrier(context.Background(), js, stream); e != nil {
			return nil, e
		}
	}
	return &Broker{JS: js, Subscription: sub, ResumeSubscription: resumeSub, AckWait: ackWait}, nil
}
func (b *Broker) Publish(ctx context.Context, id, subject string, payload []byte) error {
	if subject != Requested && subject != Ready && subject != Failed && subject != delegation.ResumeSubject {
		return errors.New("invalid speech subject")
	}
	if len(payload) == 0 || len(payload) > MaxEnvelope {
		return errors.New("invalid speech payload size")
	}
	return workspacecleanup.Publish(ctx, b.JS, id, subject, payload)
}
