package github

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"testing"

	"github.com/stretchr/testify/assert"
)

func testPrivateKey(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}))
}

func TestNewClient_Success(t *testing.T) {
	client, err := NewClient(12345, testPrivateKey(t))
	assert.NoError(t, err)
	assert.NotNil(t, client)
}

func TestNewClient_Failure(t *testing.T) {
	client, err := NewClient(12345, "")
	assert.Error(t, err)
	assert.Nil(t, client)
}

func TestClientInstallation(t *testing.T) {
	client, err := NewClient(12345, testPrivateKey(t))
	assert.NoError(t, err)

	installation := client.Installation(12345)
	assert.NotNil(t, installation)
}
