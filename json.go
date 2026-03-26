package highloadserver

import (
	"bytes"
	"errors"
	"io"

	"github.com/bytedance/sonic"
	"github.com/valyala/fasthttp"
)

func DecodeJSON(r io.Reader, dst any) error {
	decoder := sonic.ConfigStd.NewDecoder(r)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func DecodeJSONBytes(body []byte, dst any) error {
	return DecodeJSON(bytes.NewReader(body), dst)
}

func writeFastJSON(ctx *fasthttp.RequestCtx, status int, payload any) error {
	data, err := sonic.ConfigFastest.Marshal(payload)
	if err != nil {
		return err
	}
	ctx.SetStatusCode(status)
	ctx.Response.Header.SetContentType("application/json; charset=utf-8")
	ctx.Response.SetBodyRaw(data)
	return nil
}

func writeFastError(ctx *fasthttp.RequestCtx, status int, message string) {
	_ = writeFastJSON(ctx, status, map[string]string{"error": message})
}
