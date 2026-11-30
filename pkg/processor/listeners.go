package processor

import (
	"encoding/json"
	"net"
	"os"
	"strings"

	log "github.com/sirupsen/logrus"

	"github.com/tentens-tech/metrics-server/pkg/metric"
)

func (app *App) JsonExtractor(data string) [][]int {
	var openBracket, closeBracket int
	var startPosition, endPosition int
	positions := make([][]int, 0)
	for i := 0; i < len(data); i++ {
		switch {
		case data[i] == '{':
			if openBracket == 0 {
				startPosition = i
			}
			openBracket += 1
		case data[i] == '}':
			closeBracket += 1
			if openBracket == closeBracket {
				openBracket = 0
				closeBracket = 0
				endPosition = i + 1
				positions = append(positions, []int{startPosition, endPosition})
			}
		case data[i] == '\n':
			openBracket = 0
			closeBracket = 0
			startPosition = 0
			endPosition = 0
		}
	}
	return positions
}

func (app *App) CollectorUDSServer() {
	_ = os.Remove(uds)
	log.Printf("Listen uds %v for metric collection", uds)
	l, err := net.Listen("unix", uds)
	if err != nil {
		log.Printf("Listen uds error. %v", err)
		return
	}
	err = os.Chmod(uds, 0777)
	if err != nil {
		log.Warnf("Set uds file attributes error. %v", err)
		//return
	}
	for {
		fd, err := l.Accept()
		if err != nil {
			log.Printf("Accept uds message error. %v", err)
			return
		}
		app.MetricCollector(fd, uds)
	}
}

func (app *App) CollectorUDSServerPool() {
	if udsPool == "" {
		log.Debugf("UDS pool is empty")
		return
	}
	unixSocketsPath := strings.Split(udsPool, ",")
	for _, udsPath := range unixSocketsPath {
		go func(udsPath string) {
			_ = os.Remove(udsPath)
			log.Printf("Listen uds %v for metric collection", udsPath)
			l, err := net.Listen("unix", udsPath)
			if err != nil {
				log.Printf("Listen uds error. %v", err)
				return
			}
			err = os.Chmod(udsPath, 0777)
			if err != nil {
				log.Warnf("Set uds file attributes error. %v", err)
			}
			for {
				fd, err := l.Accept()
				if err != nil {
					log.Printf("Accept uds message error. %v", err)
					return
				}
				app.MetricCollector(fd, udsPath)
			}
		}(udsPath)
	}

}

func (app *App) MetricCollector(c net.Conn, source string) {
	for {
		buf := make([]byte, ListenerBuffer)
		//c.RemoteAddr()
		nr, err := c.Read(buf)
		if err != nil {
			if err.Error() != "EOF" {
				log.Warnf("Unable to read new message. %v", err)
			}
			return
		}
		data := buf[0:nr]
		dataString := string(data)

		app.RawData <- RawDataMessage{
			Data:   dataString,
			Remote: source,
		}
	}
}

func (app *App) RawDataParser() {
	var trailer string

	for {
		dataMessage := <-app.RawData
		// Prepend any leftover trailer to the newly received data
		data := trailer + dataMessage.Data
		// Clear the trailer now that it's been merged
		trailer = ""

		// Identify the start/end indices of all complete JSON objects in the buffer
		positions := app.JsonExtractor(data)

		// If none were found, save the entire buffer as the next trailer
		if len(positions) == 0 {
			trailer = data
			continue
		}

		// Otherwise, send each complete JSON fragment into the MetricBuffer
		for i, pos := range positions {
			start, end := pos[0], pos[1]
			app.MetricBuffer <- MetricBufferMessage{
				Data:   data[start:end],
				Remote: dataMessage.Remote,
			}
			// After the last object, if there's any leftover, store it as the new trailer
			if i == len(positions)-1 && end < len(data) && data[end:] != "\n" {
				trailer = data[end:]
			}
		}
	}
}

func (app *App) MetricParser() {
	for {
		select {
		case dataMessage := <-app.MetricBuffer:
			m := metric.Metric{Labels: make(map[string]string, 20)}
			log.Debugf("[RAW PARSED METRIC]: %v\n", dataMessage.Data)
			err := json.Unmarshal([]byte(dataMessage.Data), &m)
			if err != nil {
				log.Warnf("Metric %v unmarshal error, %v", dataMessage.Data, err)
			}
			log.Debugf("[RECEIVED]: %+v\n", m)
			for k, v := range extraLabels {
				m.Labels[k] = v
			}

			app.LocalMetric <- m
		}
	}
}
