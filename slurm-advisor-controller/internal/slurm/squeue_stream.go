// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"encoding/json"
	"io"

	"github.com/cockroachdb/errors"
)

func (s *slurmCluster) squeueObservations(ctx context.Context) ([]squeueObservation, error) {
	if !s.streamSqueueJSON {
		output, err := s.execute(ctx, s.roCommands, "squeue", s.squeueJSONArg())
		if err != nil {
			return nil, err
		}
		return observedJobsWithSourceFromSqueue(output.stdout)
	}

	pipeReader, pipeWriter := io.Pipe()
	var observations []squeueObservation
	var decodeErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		observations, decodeErr = observedJobsFromSqueueStream(pipeReader)
		_, _ = io.Copy(io.Discard, pipeReader)
	}()
	_, err := s.execute(ctx, executor{stdout: pipeWriter}, "squeue", s.squeueJSONArg())
	_ = pipeWriter.Close()
	<-done
	if err != nil {
		return nil, err
	}
	return observations, decodeErr
}

func observedJobsFromSqueueStream(r io.Reader) ([]squeueObservation, error) {
	var observations []squeueObservation
	err := streamSqueueJobs(r, func(jobData SlurmJob) error {
		job, include, err := observedJobFromSqueue(jobData)
		if err != nil {
			return err
		}
		if include {
			observations = append(observations, squeueObservation{
				Job:    job,
				Source: SlurmJob{StdoutExpanded: jobData.StdoutExpanded},
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return observations, nil
}

func streamSqueueJobs(r io.Reader, handle func(SlurmJob) error) error {
	dec := json.NewDecoder(r)
	if err := expectDelim(dec, '{'); err != nil {
		return err
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return err
		}
		if key != "jobs" {
			var skipped json.RawMessage
			if err := dec.Decode(&skipped); err != nil {
				return err
			}
			continue
		}
		if err := streamJobs(dec, handle); err != nil {
			return err
		}
	}
	if err := expectDelim(dec, '}'); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("failed to decode squeue output: unexpected data after the JSON document")
	}
	return nil
}

func streamJobs(dec *json.Decoder, handle func(SlurmJob) error) error {
	token, err := dec.Token()
	if err != nil || token == nil {
		return err
	}
	if token != json.Delim('[') {
		return errors.New("failed to decode squeue output: jobs is not an array")
	}
	for dec.More() {
		var job SlurmJob
		if err := dec.Decode(&job); err != nil {
			return err
		}
		if err := handle(job); err != nil {
			return err
		}
	}
	return expectDelim(dec, ']')
}

func expectDelim(dec *json.Decoder, want json.Delim) error {
	token, err := dec.Token()
	if err != nil {
		return err
	}
	if token != want {
		return errors.Newf("failed to decode squeue output: expected %q, found %v", rune(want), token)
	}
	return nil
}
