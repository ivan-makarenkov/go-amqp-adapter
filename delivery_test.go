package amqpadapter

import (
	"context"
	"errors"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

type mockAcknowledger struct {
	ackCalled  bool
	nackCalled bool
	requeue    bool
}

func (m *mockAcknowledger) Ack(tag uint64, multiple bool) error {
	m.ackCalled = true

	return nil
}

func (m *mockAcknowledger) Nack(tag uint64, multiple bool, requeue bool) error {
	m.nackCalled = true
	m.requeue = requeue

	return nil
}

func (m *mockAcknowledger) Reject(tag uint64, requeue bool) error {
	return nil
}

func TestHandleDelivery_RecoversPanicAndNacksWithoutRequeue(t *testing.T) {
	ack := &mockAcknowledger{}
	lgr := NewMockLogger()

	queue := &queueStore{
		lgr: lgr,
	}

	clnt := &client{
		queueName: QueueName("test_queue"),
		ConsumeHeadersExtractor: func(parent context.Context, _ map[string]any) context.Context {
			return parent
		},
	}

	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte("panic-body"),
	}

	queue.handleDelivery(context.Background(), clnt, func(context.Context, []byte) error {
		panic("handler panic")
	}, delivery)

	if !ack.nackCalled {
		t.Fatal("expected Nack after handler panic")
	}

	if ack.requeue {
		t.Error("Nack after panic must be without requeue")
	}

	errMsgs := lgr.GetErrorMessages()
	if len(errMsgs) == 0 {
		t.Error("expected error log about panic")
	}
}

func TestHandleDelivery_HandlerErrorWithoutPanic(t *testing.T) {
	ack := &mockAcknowledger{}
	lgr := NewMockLogger()

	queue := &queueStore{
		lgr: lgr,
	}

	clnt := &client{
		queueName: QueueName("test_queue"),
		ConsumeHeadersExtractor: func(parent context.Context, _ map[string]any) context.Context {
			return parent
		},
	}

	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte("err-body"),
	}

	queue.handleDelivery(context.Background(), clnt, func(context.Context, []byte) error {
		return errors.New("handler error")
	}, delivery)

	if !ack.nackCalled {
		t.Fatal("expected Nack on handler error without retry")
	}

	if !ack.requeue {
		t.Error("Nack on error without retry must use requeue=true")
	}
}

func TestHandleDelivery_PanicInRetryModeAcksAndCallsFailHandler(t *testing.T) {
	ack := &mockAcknowledger{}
	lgr := NewMockLogger()

	var failedJobs int
	queue := &queueStore{
		lgr: lgr,
		failJobHandler: func(job FailedJob) error {
			failedJobs++
			if job.Err == nil {
				t.Error("fail handler error = nil, want panic error")
			}

			return nil
		},
	}

	clnt := &client{
		queueName: QueueName("test_queue"),
		retry:     &RetryConfig{Delay: 1, MaxDuration: 1},
		ConsumeHeadersExtractor: func(parent context.Context, _ map[string]any) context.Context {
			return parent
		},
	}

	delivery := amqp.Delivery{
		Acknowledger: ack,
		Body:         []byte("panic-body"),
	}

	queue.handleDelivery(context.Background(), clnt, func(context.Context, []byte) error {
		panic("handler panic")
	}, delivery)

	if !ack.ackCalled {
		t.Fatal("expected Ack after handler panic in retry mode")
	}

	if ack.nackCalled {
		t.Error("retry-mode panic must not Nack into the delay DLX")
	}

	if failedJobs != 1 {
		t.Errorf("fail handler calls = %d, want 1", failedJobs)
	}
}
