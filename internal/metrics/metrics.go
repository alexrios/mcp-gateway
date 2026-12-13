package metrics

import (
	"context"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

const meterName = "mcpgw"

// Instruments holds the OpenTelemetry metric instruments emitted by mcpgw.
type Instruments struct {
	Requests           metric.Int64Counter
	Errors             metric.Int64Counter
	CacheHits          metric.Int64Counter
	CacheMisses        metric.Int64Counter
	BlobOffloads       metric.Int64Counter
	TokensSaved        metric.Int64Counter
	ToolCalls          metric.Int64Counter
	RequestDurationSec metric.Float64Histogram
}

var (
	current atomic.Pointer[Instruments]
	enabled atomic.Bool

	attrToolExecute = metric.WithAttributeSet(attribute.NewSet(attribute.String("tool", "execute")))
	attrToolSearch  = metric.WithAttributeSet(attribute.NewSet(attribute.String("tool", "search_tools")))
)

func init() {
	inst, _ := newInstruments(noop.NewMeterProvider().Meter(meterName))
	current.Store(inst)
}

func newInstruments(m metric.Meter) (*Instruments, error) {
	inst := &Instruments{}
	var err error
	if inst.Requests, err = m.Int64Counter("mcpgw.requests",
		metric.WithDescription("Total MCP gateway tool requests")); err != nil {
		return nil, err
	}
	if inst.Errors, err = m.Int64Counter("mcpgw.errors",
		metric.WithDescription("Total MCP gateway tool request errors")); err != nil {
		return nil, err
	}
	if inst.CacheHits, err = m.Int64Counter("mcpgw.cache.hits",
		metric.WithDescription("Total response cache hits")); err != nil {
		return nil, err
	}
	if inst.CacheMisses, err = m.Int64Counter("mcpgw.cache.misses",
		metric.WithDescription("Total response cache misses")); err != nil {
		return nil, err
	}
	if inst.BlobOffloads, err = m.Int64Counter("mcpgw.blobs.offloads",
		metric.WithDescription("Total large payload blob offloads")); err != nil {
		return nil, err
	}
	if inst.TokensSaved, err = m.Int64Counter("mcpgw.tokens.saved",
		metric.WithDescription("Total schema tokens saved relative to classic MCP tool exposure")); err != nil {
		return nil, err
	}
	if inst.ToolCalls, err = m.Int64Counter("mcpgw.upstream.calls",
		metric.WithDescription("Total upstream MCP tool calls executed")); err != nil {
		return nil, err
	}
	if inst.RequestDurationSec, err = m.Float64Histogram("mcpgw.request.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of MCP gateway tool requests in seconds")); err != nil {
		return nil, err
	}
	return inst, nil
}

// Init configures the global OpenTelemetry MeterProvider.
//
// When OTEL_EXPORTER_OTLP_ENDPOINT and OTEL_EXPORTER_OTLP_METRICS_ENDPOINT are
// both unset, Init installs the no-op provider, keeps Enabled() false for zero
// runtime overhead, and returns a no-op shutdown function.
// When either endpoint is set, Init configures an OTLP/HTTP exporter targeting
// the OpenTelemetry Collector (otelcol) with service.name="mcpgw" and returns
// a shutdown function that flushes buffered metrics.
func Init(ctx context.Context) (func(context.Context) error, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	endpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	metricsEndpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"))
	if endpoint == "" && metricsEndpoint == "" {
		mp := noop.NewMeterProvider()
		if err := SetMeterProvider(mp); err != nil {
			return nil, err
		}
		return func(context.Context) error { return nil }, nil
	}

	exp, err := otlpmetrichttp.New(ctx)
	if err != nil {
		return nil, err
	}
	res, err := resource.New(ctx,
		resource.WithFromEnv(),
		resource.WithAttributes(semconv.ServiceName("mcpgw")),
	)
	if err != nil {
		_ = exp.Shutdown(ctx)
		return nil, err
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp)),
	)
	if err := SetMeterProvider(mp); err != nil {
		_ = mp.Shutdown(ctx)
		return nil, err
	}
	return mp.Shutdown, nil
}

// SetMeterProvider installs mp as the global OpenTelemetry MeterProvider, binds
// mcpgw's metric instruments to otel.Meter("mcpgw"), and updates Enabled() to
// false for a nil or no-op provider and true otherwise.
func SetMeterProvider(mp metric.MeterProvider) error {
	if mp == nil {
		mp = noop.NewMeterProvider()
	}
	var isNoop bool
	switch mp.(type) {
	case noop.MeterProvider, *noop.MeterProvider:
		isNoop = true
	}

	otel.SetMeterProvider(mp)
	inst, err := newInstruments(otel.Meter(meterName))
	if err != nil {
		return err
	}
	if isNoop {
		enabled.Store(false)
		current.Store(inst)
	} else {
		current.Store(inst)
		enabled.Store(true)
	}
	return nil
}

// Enabled reports whether a non-noop OpenTelemetry MeterProvider is active.
// Callers on hot paths can check Enabled() to skip metric work with ~0.3ns and
// zero heap allocations when OTel export is disabled.
func Enabled() bool {
	return enabled.Load()
}

// Current returns the active set of OpenTelemetry instruments.
func Current() *Instruments {
	return current.Load()
}

func toolAttrOpt(kind string) metric.MeasurementOption {
	switch kind {
	case "execute":
		return attrToolExecute
	case "search_tools":
		return attrToolSearch
	case "":
		return nil
	default:
		return metric.WithAttributes(attribute.String("tool", kind))
	}
}

// RecordRequest records all gateway request counters and duration histogram for
// a single MCP tool invocation. When OpenTelemetry export is disabled, it
// returns immediately with an inlineable atomic load and zero heap allocations.
func RecordRequest(
	ctx context.Context,
	kind string,
	isErr bool,
	cacheHits, cacheMisses, toolCalls, blobOffloads, tokensSaved int64,
	elapsed time.Duration,
) {
	if !enabled.Load() {
		return
	}
	recordRequestEnabled(ctx, kind, isErr, cacheHits, cacheMisses, toolCalls, blobOffloads, tokensSaved, elapsed)
}

func recordRequestEnabled(
	ctx context.Context,
	kind string,
	isErr bool,
	cacheHits, cacheMisses, toolCalls, blobOffloads, tokensSaved int64,
	elapsed time.Duration,
) {
	if ctx == nil {
		ctx = context.Background()
	}
	inst := current.Load()
	opt := toolAttrOpt(kind)

	if opt != nil {
		inst.Requests.Add(ctx, 1, opt)
	} else {
		inst.Requests.Add(ctx, 1)
	}
	if isErr {
		if opt != nil {
			inst.Errors.Add(ctx, 1, opt)
		} else {
			inst.Errors.Add(ctx, 1)
		}
	}
	if cacheHits > 0 {
		inst.CacheHits.Add(ctx, cacheHits)
	}
	if cacheMisses > 0 {
		inst.CacheMisses.Add(ctx, cacheMisses)
	}
	if toolCalls > 0 {
		inst.ToolCalls.Add(ctx, toolCalls)
	}
	if blobOffloads > 0 {
		inst.BlobOffloads.Add(ctx, blobOffloads)
	}
	if tokensSaved > 0 {
		inst.TokensSaved.Add(ctx, tokensSaved)
	}

	dur := elapsed.Seconds()
	if dur < 0 {
		dur = 0
	}
	if opt != nil {
		inst.RequestDurationSec.Record(ctx, dur, opt)
	} else {
		inst.RequestDurationSec.Record(ctx, dur)
	}
}
