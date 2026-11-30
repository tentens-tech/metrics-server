package processor

import (
	"fmt"
	"runtime"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	log "github.com/sirupsen/logrus"
)

type MetricRegistry struct {
	Counter       map[string]*prometheus.CounterVec
	Gauge         map[string]*prometheus.GaugeVec
	Histogram     map[string]*prometheus.HistogramVec
	Deadline      map[string]*MetricTTL
	CleanUpPeriod *time.Ticker
}

type MetricTTL struct {
	Name    string
	Type    string
	LabelKV LabelKV
	Time    time.Time
}

type LabelKV []string

func (kv *LabelKV) ToMap() map[string]string {
	if kv == nil {
		return nil
	}
	m := make(map[string]string, len(*kv)/2)
	for i := 0; i < len(*kv)-1; i += 2 {
		k := (*kv)[i]
		v := (*kv)[i+1]
		m[k] = v
	}
	return m
}

func (kv *LabelKV) ToLVI(name string) string {
	if kv == nil {
		return ""
	}
	return fmt.Sprintf("%v-%v", name, *kv)
}

func (kv *LabelKV) ToLI(name string) string {
	if kv == nil {
		return ""
	}
	var labelIndex []string
	for i := 0; i < len(*kv)-1; i += 2 {
		k := (*kv)[i]
		labelIndex = append(labelIndex, k)
	}
	return fmt.Sprintf("%v-%v", name, labelIndex)
}

func (r *MetricRegistry) AddDeadline(mTTL *MetricTTL) {
	if !metricCleanUp {
		return
	}
	log.Debugf("Add deadline for %+v", mTTL)
	r.Deadline[mTTL.LabelKV.ToLVI(mTTL.Name)] = mTTL
}

func (app *App) CleanUpStaledMetrics() {
	if !metricCleanUp {
		return
	}
	select {
	case <-app.MetricRegistry.CleanUpPeriod.C:
		t := time.Now()
		log.Printf("Start metric clean up, mem: %v", memAlloc())
		for _, mTTl := range app.MetricRegistry.Deadline {
			log.Debugf("Process %+v", mTTl)
			if time.Now().After(mTTl.Time) {
				switch mTTl.Type {
				case "inc":
					index := mTTl.LabelKV.ToLI(mTTl.Name)
					app.MetricRegistry.Counter[index].DeletePartialMatch(mTTl.LabelKV.ToMap())
					log.Warnf("Deleted staled counter metric %v, with labels %v", mTTl.Name, mTTl.LabelKV.ToLVI(mTTl.Name))
					delete(app.MetricRegistry.Deadline, mTTl.LabelKV.ToLVI(mTTl.Name))
					app.deletedMetrics.WithLabelValues(mTTl.Type).Inc()
				case "set":
					app.MetricRegistry.Gauge[mTTl.LabelKV.ToLI(mTTl.Name)].DeletePartialMatch(mTTl.LabelKV.ToMap())
					log.Warnf("Deleted staled gauge metric %v, with labels %v", mTTl.Name, mTTl.LabelKV.ToLVI(mTTl.Name))
					delete(app.MetricRegistry.Deadline, mTTl.LabelKV.ToLVI(mTTl.Name))
					app.deletedMetrics.WithLabelValues(mTTl.Type).Inc()
				case "obs":
					app.MetricRegistry.Histogram[mTTl.LabelKV.ToLI(mTTl.Name)].DeletePartialMatch(mTTl.LabelKV.ToMap())
					log.Warnf("Deleted staled histogram metric %v, with labels %v", mTTl.Name, mTTl.LabelKV.ToLVI(mTTl.Name))
					delete(app.MetricRegistry.Deadline, mTTl.LabelKV.ToLVI(mTTl.Name))
					app.deletedMetrics.WithLabelValues(mTTl.Type).Inc()
				default:
					log.Warnf("Staled unknown type of metric %v %+v", mTTl.LabelKV.ToLI(mTTl.Name), mTTl)
					delete(app.MetricRegistry.Deadline, mTTl.LabelKV.ToLVI(mTTl.Name))
					app.deletedMetrics.WithLabelValues(mTTl.Type).Inc()
				}
			}
		}
		runtime.GC()
		eTime := time.Since(t)

		staledStorageLen := len(app.MetricRegistry.Deadline)
		log.Printf("Clean up exec time: %v, storage: %v, cregistry: %v, gregistry: %v, hregistry: %v, mem: %v",
			eTime.Seconds(), staledStorageLen, len(app.MetricRegistry.Counter),
			len(app.MetricRegistry.Gauge), len(app.MetricRegistry.Histogram), memAlloc())
		app.staledDuration.WithLabelValues().Observe(eTime.Seconds())
		app.staledStorage.WithLabelValues().Set(float64(staledStorageLen))

	default:
		return
	}
}

func memAlloc() string {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return fmt.Sprintf("%d KB", m.Alloc/1024)
}
