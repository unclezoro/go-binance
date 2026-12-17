package binance

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/adshao/go-binance/v2/common"
	"github.com/gorilla/websocket"
	"github.com/shopspring/decimal"
)

var (
	BaseWsSBEMainURL    = "wss://stream-sbe.binance.com"
	BaseWsSBETestnetURL = "wss://stream-sbe.testnet.binance.vision"
)

// WsSBEBestBidAskHandler receives an update to the best bid or ask.
type WsSBEBestBidAskHandler func(event *WsSBEBestBidAskEvent)

// WsSBEBestBidAskServe subscribes to a Spot SBE best bid/ask stream.
// apiKey must be an Ed25519 API key. No private key or signature is needed.
func WsSBEBestBidAskServe(symbol, apiKey string, handler WsSBEBestBidAskHandler, errHandler ErrHandler) (doneC, stopC chan struct{}, err error) {
	return WsCombinedSBEBestBidAskServe([]string{symbol}, apiKey, handler, errHandler)
}

// WsCombinedSBEBestBidAskServe subscribes to up to 1024 Spot SBE best bid/ask
// streams on one connection. Close stopC to stop and wait for doneC to close.
func WsCombinedSBEBestBidAskServe(symbols []string, apiKey string, handler WsSBEBestBidAskHandler, errHandler ErrHandler) (doneC, stopC chan struct{}, err error) {
	baseURL := BaseWsSBEMainURL
	if UseTestnet {
		baseURL = BaseWsSBETestnetURL
	} else if UseDemo {
		return nil, nil, errors.New("SBE market data streams do not support demo")
	}
	if strings.TrimSpace(apiKey) == "" {
		return nil, nil, errors.New("SBE market data streams require an Ed25519 API key")
	}
	if len(symbols) == 0 || len(symbols) > 1024 {
		return nil, nil, errors.New("SBE subscriptions require 1 to 1024 symbols")
	}
	if handler == nil || errHandler == nil {
		return nil, nil, errors.New("SBE subscriptions require both event and error handlers")
	}
	streams := make([]string, len(symbols))
	for i, symbol := range symbols {
		if symbol == "" || strings.ContainsAny(symbol, " \t\r\n/@?#&%") || !utf8.ValidString(symbol) {
			return nil, nil, fmt.Errorf("invalid SBE symbol at index %d", i)
		}
		streams[i] = url.QueryEscape(strings.ToLower(symbol)) + "@bestBidAsk"
	}
	endpoint := baseURL + "/ws/" + streams[0]
	if len(streams) > 1 {
		endpoint = baseURL + "/stream?streams=" + strings.Join(streams, "/")
	}
	cfg := newWsConfig(endpoint)
	cfg.Header.Set("X-MBX-APIKEY", apiKey)
	return wsServeFrames(cfg, func(messageType int, message []byte) {
		if messageType == websocket.TextMessage {
			if err := sbeControlError(message); err != nil {
				errHandler(err)
			}
			return
		}
		event, err := decodeSBEBestBidAsk(message)
		if err != nil {
			errHandler(err)
			return
		}
		handler(event)
	}, errHandler, wsKeepalive)
}

func sbeControlError(message []byte) error {
	var control struct {
		common.APIError
		Event        string `json:"e"`
		EventTime    int64  `json:"E"`
		ShutdownTime int64  `json:"T"`
	}
	if err := json.Unmarshal(message, &control); err != nil {
		return err
	}
	if control.IsValid() {
		return &control.APIError
	}
	if control.Event == "serverShutdown" {
		return fmt.Errorf("SBE serverShutdown at %d: reconnect to resume updates", control.ShutdownTime)
	}
	return nil
}

// WsSBEBestBidAskEvent holds the raw values from a Spot SBE best bid/ask update.
// Prices and quantities are integer mantissas. Multiply by 10^PriceExponent
// or 10^QtyExponent respectively, or call BookTicker for decimal strings.
type WsSBEBestBidAskEvent struct {
	EventTime     int64 // Unix microseconds
	BookUpdateID  int64
	PriceExponent int8
	QtyExponent   int8
	BidPrice      int64
	BidQty        int64
	AskPrice      int64
	AskQty        int64
	Symbol        string
}

// BookTicker converts the quote to the SDK's book ticker format without rounding.
func (e *WsSBEBestBidAskEvent) BookTicker() WsBookTickerEvent {
	return WsBookTickerEvent{
		UpdateID:     e.BookUpdateID,
		Symbol:       e.Symbol,
		BestBidPrice: decimal.New(e.BidPrice, int32(e.PriceExponent)).String(),
		BestBidQty:   decimal.New(e.BidQty, int32(e.QtyExponent)).String(),
		BestAskPrice: decimal.New(e.AskPrice, int32(e.PriceExponent)).String(),
		BestAskQty:   decimal.New(e.AskQty, int32(e.QtyExponent)).String(),
	}
}

// BestBidAskStreamEvent in https://github.com/binance/binance-spot-api-docs/blob/master/sbe/schemas/stream_1_0.xml
func decodeSBEBestBidAsk(frame []byte) (*WsSBEBestBidAskEvent, error) {
	const headerLen, blockLen, templateID = 8, 50, 10001
	if len(frame) < headerLen+blockLen+1 {
		return nil, errors.New("truncated SBE best bid/ask frame")
	}
	le := binary.LittleEndian
	block, template := le.Uint16(frame), le.Uint16(frame[2:])
	schema, version := le.Uint16(frame[4:]), le.Uint16(frame[6:])
	if block != blockLen || template != templateID || schema != 1 || version != 0 {
		return nil, fmt.Errorf("unexpected SBE best bid/ask header: block=%d template=%d schema=%d version=%d", block, template, schema, version)
	}
	body := frame[headerLen:]
	symbol := body[blockLen+1:]
	if len(symbol) == 0 || len(symbol) != int(body[blockLen]) || !utf8.Valid(symbol) {
		return nil, errors.New("invalid SBE best bid/ask symbol")
	}
	return &WsSBEBestBidAskEvent{
		EventTime:     int64(le.Uint64(body)),
		BookUpdateID:  int64(le.Uint64(body[8:])),
		PriceExponent: int8(body[16]),
		QtyExponent:   int8(body[17]),
		BidPrice:      int64(le.Uint64(body[18:])),
		BidQty:        int64(le.Uint64(body[26:])),
		AskPrice:      int64(le.Uint64(body[34:])),
		AskQty:        int64(le.Uint64(body[42:])),
		Symbol:        string(symbol),
	}, nil
}
