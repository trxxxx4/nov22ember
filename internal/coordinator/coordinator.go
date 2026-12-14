package coordinator

import (
	"context"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

type MessageState struct {
	Message kafka.Message
	Done    bool
}

type CommitCoordinator struct {
	messages map[int][]MessageState
	AckChan  chan kafka.Message
	RegChan  chan kafka.Message
	reader   *kafka.Reader
	logger   *slog.Logger
}

func NewCommitCoordinator(reader *kafka.Reader, logger *slog.Logger) *CommitCoordinator {
	messages := make(map[int][]MessageState)

	return &CommitCoordinator{
		messages: messages,
		reader:   reader,
		AckChan:  make(chan kafka.Message, 1000),
		RegChan:  make(chan kafka.Message, 1000),
		logger:   logger,
	}
}

func (c *CommitCoordinator) Run(ctx context.Context, cancel context.CancelFunc) error {
	ticker := time.NewTicker(time.Second)
	for {
		select {
		case msg, ok := <-c.AckChan:
			if !ok {
				for i := range c.messages {
					if last, found, ind := getCommitOffset(c.messages[i]); found {
						if err := c.reader.CommitMessages(ctx, last); err != nil {
							c.logger.Error("reader CommitMessages error",
								"error", err)

						} else {
							c.messages[i] = c.messages[i][ind+1:]
						}
					}
				}
				if len(c.messages) == 0 {
					str := "reader CommitMessages on turning off for partition completed; bucket was already empty"
					c.logger.Info(str)
				}
				c.logger.Info("acknowledgement channel is closed")
				cancel()
				return nil
			}
			c.Ack(msg)
		case msg := <-c.RegChan:

			c.Register(msg)
		case <-ticker.C:
			for i := range c.messages {
				if last, found, ind := getCommitOffset(c.messages[i]); found {
					if err := c.reader.CommitMessages(ctx, last); err != nil {
						c.logger.Error("reader CommitMessages error",
							"error", err)

					} else {
						c.messages[i] = c.messages[i][ind+1:]
					}
				}
			}

		}
	}
}

func (c *CommitCoordinator) Ack(msg kafka.Message) {
	partition := c.messages[msg.Partition]

	for i := range partition {
		if partition[i].Message.Offset == msg.Offset {
			partition[i].Done = true
			break
		}
	}

	c.messages[msg.Partition] = partition
}

func getCommitOffset(messages []MessageState) (kafka.Message, bool, int) {
	var lastDone kafka.Message
	found := false
	var ind int
	for i, msg := range messages {
		if !msg.Done {
			break
		}

		lastDone = msg.Message
		ind = i
		found = true
	}

	return lastDone, found, ind
}

func (c *CommitCoordinator) Register(msg kafka.Message) {

	c.messages[msg.Partition] = append(
		c.messages[msg.Partition],
		MessageState{
			Message: msg,
			Done:    false,
		},
	)
}
