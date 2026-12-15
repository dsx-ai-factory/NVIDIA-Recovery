// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package slurm

import (
	"context"
	"encoding/json"
	"io"
	"reflect"
	"strings"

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
		observations, decodeErr = observedJobsFromSqueueStream(pipeReader, s.warnRepeatedJobsKey)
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

func observedJobsFromSqueueStream(r io.Reader, onRepeatedJobs func()) ([]squeueObservation, error) {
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
	}, onRepeatedJobs)
	if err != nil {
		return nil, err
	}
	return observations, nil
}

func (s *slurmCluster) warnRepeatedJobsKey() {
	if s.logger != nil {
		s.logger.Warn("ignoring repeated jobs key in squeue output")
	}
}

func streamSqueueJobs(r io.Reader, handle func(SlurmJob) error, onRepeatedJobs func()) error {
	var envelope SqueueData
	fields := envelopeFields(&envelope)
	var seenJobs bool
	dec := json.NewDecoder(r)
	if err := expectDelim(dec, '{'); err != nil {
		return err
	}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		key := token.(string)
		// jobs is case-sensitive and must be written lowercase to be detected.
		if key != "jobs" {
			// Known keys are case-sensitive; unknown keys are skipped.
			field, known := fields[key]
			if !known {
				field = &json.RawMessage{}
			}
			if err := dec.Decode(field); err != nil {
				return errors.Wrapf(err, "failed to decode squeue output field %q", key)
			}
			continue
		}
		// A repeated jobs key is ignored with a warning.
		if seenJobs {
			onRepeatedJobs()
			handle = func(SlurmJob) error { return nil }
		}
		seenJobs = true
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

func envelopeFields(envelope *SqueueData) map[string]any {
	fields := map[string]any{}
	value := reflect.ValueOf(envelope).Elem()
	for i := range value.NumField() {
		name, _, _ := strings.Cut(value.Type().Field(i).Tag.Get("json"), ",")
		if name != "" && name != "jobs" {
			fields[name] = value.Field(i).Addr().Interface()
		}
	}
	return fields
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
