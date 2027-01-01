package runtime

import (
	"context"
	"errors"
	"fmt"
)

// ExecutionImageResolution is the immutable content identity Relay resolved for
// one Prepared handle during pre-claim inspection. It is invocation-scoped: the
// runner carries it on that invocation's context, and Execute honors it only for
// the exact same Manager and Prepared generation/reference. It is never cached
// on the Manager, so direct callers and later invocations still inspect.
type ExecutionImageResolution struct {
	valid       bool
	manager     *Manager
	prepared    *Prepared
	name        string
	ref         string
	fingerprint string
	image       resolvedImage
}

// Valid reports whether this resolution carries a usable resolved identity.
func (r ExecutionImageResolution) Valid() bool {
	return r.valid
}

// matches reports whether this resolution belongs to exactly m and prepared.
// The pointer identity binds the result to one Prepared generation handle, and
// the captured fields guard against a mutated handle; any mismatch falls back to
// a fresh inspection.
func (r ExecutionImageResolution) matches(m *Manager, prepared *Prepared) bool {
	if !r.valid || m == nil || prepared == nil || r.manager != m || r.prepared != prepared {
		return false
	}
	return r.name == prepared.Name &&
		r.ref == prepared.Image &&
		r.fingerprint == prepared.Fingerprint &&
		r.image.ref == prepared.Image
}

type executionImageResolutionKey struct{}

// WithExecutionImageResolution attaches a pre-claim image resolution to ctx for
// the invocation's execution. An invalid resolution returns ctx unchanged.
func WithExecutionImageResolution(
	ctx context.Context, resolution ExecutionImageResolution,
) context.Context {
	if ctx == nil || !resolution.valid {
		return ctx
	}
	return context.WithValue(ctx, executionImageResolutionKey{}, resolution)
}

// ExecutionImageResolutionFrom returns the invocation-scoped image resolution
// carried by ctx, if any.
func ExecutionImageResolutionFrom(ctx context.Context) (ExecutionImageResolution, bool) {
	if ctx == nil {
		return ExecutionImageResolution{}, false
	}
	resolution, ok := ctx.Value(executionImageResolutionKey{}).(ExecutionImageResolution)
	return resolution, ok
}

func newExecutionImageResolution(
	m *Manager, prepared *Prepared, img resolvedImage,
) ExecutionImageResolution {
	return ExecutionImageResolution{
		valid:       true,
		manager:     m,
		prepared:    prepared,
		name:        prepared.Name,
		ref:         prepared.Image,
		fingerprint: prepared.Fingerprint,
		image:       img,
	}
}

// ResolveExecutionImage inspects prepared's app image and returns its immutable
// content identity so a pre-claim availability check can transfer the successful
// resolution to the invocation's Execute, avoiding a duplicate successful
// inspection. A confirmed absent image wraps ErrImageNotFound; any other inspect
// failure is returned as an inconclusive error (never misclassified as image
// loss) and carries no resolution. A no-runtime app or a Manager with no Docker
// client/inspection seam returns a zero resolution and nil error.
func (m *Manager) ResolveExecutionImage(
	ctx context.Context, prepared *Prepared,
) (ExecutionImageResolution, error) {
	if m == nil || prepared == nil || prepared.Image == "" {
		return ExecutionImageResolution{}, nil
	}
	if m.resolveImageIdentityFn == nil && m.cli == nil {
		return ExecutionImageResolution{}, nil
	}
	if m.resolveImageIdentityFn != nil {
		resolved, err := m.resolveImageIdentityFn(ctx, prepared.Image, prepared.Fingerprint)
		if err != nil {
			if errors.Is(err, ErrImageNotFound) {
				return ExecutionImageResolution{}, fmt.Errorf("inspect image %q: %w", prepared.Image, err)
			}
			return ExecutionImageResolution{}, fmt.Errorf("check image %q: %w", prepared.Image, err)
		}
		resolved.ref = prepared.Image
		if resolved.fingerprint == "" {
			resolved.fingerprint = prepared.Fingerprint
		}
		return newExecutionImageResolution(m, prepared, resolved), nil
	}
	id, labelFingerprint, _, err := m.inspectImageContent(ctx, prepared.Image)
	if err != nil {
		if errors.Is(err, ErrImageNotFound) {
			return ExecutionImageResolution{}, fmt.Errorf("inspect image %q: %w", prepared.Image, err)
		}
		return ExecutionImageResolution{}, fmt.Errorf("check image %q: %w", prepared.Image, err)
	}
	img := resolvedImage{
		ref:         prepared.Image,
		id:          id,
		fingerprint: prepared.Fingerprint,
	}
	if labelFingerprint != "" {
		img.fingerprint = labelFingerprint
	}
	return newExecutionImageResolution(m, prepared, img), nil
}

func (m *Manager) executionImageIdentity(
	ctx context.Context, prepared *Prepared,
) (resolvedImage, error) {
	if resolution, ok := ExecutionImageResolutionFrom(ctx); ok && resolution.matches(m, prepared) {
		return resolution.image, nil
	}
	return m.resolveExecutionImageIdentity(ctx, prepared.Image, prepared.Fingerprint)
}
