package beckn

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
)

// BecknMessage represents a Beckn protocol message
type BecknMessage struct {
	Context BecknContext   `json:"context"`
	Message interface{}   `json:"message"`
	Error  *BecknError    `json:"error,omitempty"`
}

// BecknContext represents the context part of a Beckn message
type BecknContext struct {
	Domain       string `json:"domain"`
	Country      string `json:"country"`
	City         string `json:"city"`
	Action       string `json:"action"`
	CoreVersion  string `json:"core_version"`
	BppID        string `json:"bpp_id"`
	BppURI       string `json:"bpp_uri"`
	Timestamp    string `json:"timestamp"`
	MessageID    string `json:"message_id"`
	Transaction  string `json:"transaction_id"`
}

// BecknError represents error information in Beckn messages
type BecknError struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// SigningKeyPair represents Ed25519 key pair for Beckn signing
type SigningKeyPair struct {
	PrivateKey ed25519.PrivateKey
	PublicKey  ed25519.PublicKey
}

// NewSigningKeyPair generates a new Ed25519 key pair for Beckn signing
func NewSigningKeyPair() (*SigningKeyPair, error) {
	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to generate Ed25519 key pair: %w", err)
	}

	return &SigningKeyPair{
		PrivateKey: privKey,
		PublicKey:  pubKey,
	}, nil
}

// SignMessage signs a Beckn message using Ed25519
func (kp *SigningKeyPair) SignMessage(message *BecknMessage) (string, error) {
	// Convert message to canonical JSON
	messageBytes, err := json.Marshal(message)
	if err != nil {
		return "", fmt.Errorf("failed to marshal message: %w", err)
	}

	// Sign the message
	signature := ed25519.Sign(kp.PrivateKey, messageBytes)
	
	// Encode signature as base64
	signatureBase64 := base64.StdEncoding.EncodeToString(signature)

	return signatureBase64, nil
}

// VerifySignature verifies a Beckn message signature
func (kp *SigningKeyPair) VerifySignature(message *BecknMessage, signatureBase64 string) (bool, error) {
	// Decode signature from base64
	signature, err := base64.StdEncoding.DecodeString(signatureBase64)
	if err != nil {
		return false, fmt.Errorf("failed to decode signature: %w", err)
	}

	// Convert message to canonical JSON
	messageBytes, err := json.Marshal(message)
	if err != nil {
		return false, fmt.Errorf("failed to marshal message: %w", err)
	}

	// Verify the signature
	return ed25519.Verify(kp.PublicKey, messageBytes, signature), nil
}

// CreateContext creates a new Beckn context
func CreateContext(domain, country, city, action, coreVersion, bppID, bppURI string) BecknContext {
	return BecknContext{
		Domain:      domain,
		Country:     country,
		City:        city,
		Action:      action,
		CoreVersion: coreVersion,
		BppID:       bppID,
		BppURI:      bppURI,
		Timestamp:   time.Now().Format(time.RFC3339),
		MessageID:   fmt.Sprintf("msg_%d", time.Now().Unix()),
		Transaction: fmt.Sprintf("txn_%d", time.Now().Unix()),
	}
}

// CreateError creates a Beckn error
func CreateError(errorType, code, message string) *BecknError {
	return &BecknError{
		Type:    errorType,
		Code:    code,
		Message: message,
	}
}

// ValidateMessage validates a Beckn message structure
func ValidateMessage(message *BecknMessage) error {
	if message.Context.Domain == "" {
		return fmt.Errorf("domain is required in context")
	}
	if message.Context.Action == "" {
		return fmt.Errorf("action is required in context")
	}
	if message.Context.MessageID == "" {
		return fmt.Errorf("message_id is required in context")
	}
	if message.Context.Transaction == "" {
		return fmt.Errorf("transaction_id is required in context")
	}
	
	return nil
}

// GetPublicKeyString returns the public key as a base64 string
func (kp *SigningKeyPair) GetPublicKeyString() string {
	return base64.StdEncoding.EncodeToString(kp.PublicKey)
}

// GetPrivateKeyString returns the private key as a base64 string
func (kp *SigningKeyPair) GetPrivateKeyString() string {
	return base64.StdEncoding.EncodeToString(kp.PrivateKey)
}

// LoadSigningKeyPair loads a key pair from base64 strings
func LoadSigningKeyPair(publicKeyBase64, privateKeyBase64 string) (*SigningKeyPair, error) {
	publicKey, err := base64.StdEncoding.DecodeString(publicKeyBase64)
	if err != nil {
		return nil, fmt.Errorf("failed to decode public key: %w", err)
	}

	privateKey, err := base64.StdEncoding.DecodeString(privateKeyBase64)
	if err != nil {
		return nil, fmt.Errorf("failed to decode private key: %w", err)
	}

	if len(publicKey) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid public key size")
	}

	if len(privateKey) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("invalid private key size")
	}

	return &SigningKeyPair{
		PublicKey:  ed25519.PublicKey(publicKey),
		PrivateKey: ed25519.PrivateKey(privateKey),
	}, nil
}
