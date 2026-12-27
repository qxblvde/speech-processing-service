package messaging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/DictAI/Microservices/contracts/speech/delegation"
)

func (w *Worker) resumeRequest(ctx context.Context, payload []byte) (Request, error) {
	var out Request
	var resume delegation.Resume
	if w.Grants == nil || len(payload) > MaxEnvelope {
		return out, delegation.ErrDenied
	}
	d := json.NewDecoder(bytes.NewReader(payload))
	d.DisallowUnknownFields()
	if err := d.Decode(&resume); err != nil {
		return out, err
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return out, errors.New("trailing resume")
	}
	if resume.Subject != delegation.ResumeSubject || resume.EventID == "" || resume.JobID == "" || len(resume.GrantID) != 43 || resume.Generation < 1 {
		return out, errors.New("invalid resume")
	}
	if err := w.Grants.ValidateResume(ctx, resume); err != nil {
		return out, err
	}
	var owner string
	if err := w.Grants.DB.QueryRow(ctx, `SELECT owner_user_id FROM speech_jobs WHERE job_id=$1`, resume.JobID).Scan(&owner); err != nil {
		return out, err
	}
	record, err := w.Delivery.Repository.GetForOwner(ctx, resume.JobID, owner)
	if err != nil {
		return out, err
	}
	return Request{Subject: Requested, EventID: resume.EventID, Job: record.Job, Delegation: &delegation.Reference{Version: "1", GrantID: resume.GrantID}}, nil
}
