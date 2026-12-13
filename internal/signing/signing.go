package signing

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
)

const prefix = "whsec_"

var (
	ErrInvalidSignature = errors.New("invalid signature")
	ErrTimestamp        = errors.New("timestamp outside tolerance")
)

func NewSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return prefix + base64.StdEncoding.EncodeToString(b), nil
}

func Sign(secret, msgID string, ts time.Time, body []byte) (string, error) {
	return sign(secret, msgID, strconv.FormatInt(ts.Unix(), 10), body)
}

func sign(secret, msgID, ts string, body []byte) (string, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, prefix))
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(msgID + "." + ts + "."))
	mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

func Verify(secret, msgID, tsHeader, sigHeader string, body []byte, tolerance time.Duration, now time.Time) error {
	sec, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil {
		return ErrTimestamp
	}
	diff := now.Sub(time.Unix(sec, 0))
	if diff > tolerance || diff < -tolerance {
		return ErrTimestamp
	}
	expected, err := sign(secret, msgID, tsHeader, body)
	if err != nil {
		return err
	}
	for _, s := range strings.Fields(sigHeader) {
		if hmac.Equal([]byte(s), []byte(expected)) {
			return nil
		}
	}
	return ErrInvalidSignature
}
