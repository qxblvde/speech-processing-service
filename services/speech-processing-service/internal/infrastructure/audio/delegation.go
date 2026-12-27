package audio

import (
	"context"
	"errors"
	"io"

	"github.com/DictAI/Microservices/contracts/speech/delegation"
	app "github.com/DictAI/Microservices/services/speech-processing-service/internal/application"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
)

type BoundSource struct {
	Source   app.AudioSource
	Registry *delegation.Registry
	Job      app.Job
}

func (s BoundSource) Open(ctx context.Context, r app.AudioRequest) (io.ReadCloser, error) {
	if s.Registry == nil || s.Source == nil || r.RecordingID != s.Job.RecordingID || r.OwnerUserID != s.Job.Access.OwnerUserID {
		return nil, delegation.ErrDenied
	}
	t, err := s.Registry.Current(ctx, s.Job.ID, s.Job.Access.OwnerUserID)
	if err != nil {
		return nil, err
	}
	if t.Version != s.Job.ProcessingVersion || t.AudioID != r.RecordingID {
		return nil, delegation.ErrDenied
	}
	return s.Source.Open(delegation.WithTuple(ctx, t), r)
}
func authorizationError(err error) error {
	if err == nil {
		return nil
	}
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.Domain == "dictai" && info.Reason == "PROCESSING_GRANT_REAUTHORIZATION" {
			return errors.Join(delegation.ErrRenewable, err)
		}
	}
	return err
}
