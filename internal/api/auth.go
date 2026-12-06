package api

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha512"
	"crypto/subtle"
	"net/http"

	"github.com/Entropic-Works/kafka-connect-healer/internal/config"
)

func basicAuth(next http.Handler, auth config.AuthConfiguration) http.Handler {
	if !auth.Enabled {
		return next
	}

	// Independent ephemeral keys keep the fixed-length credential tags separate.
	usernameKey := make([]byte, 32)
	passwordKey := make([]byte, 32)
	rand.Read(usernameKey)
	rand.Read(passwordKey)
	expectedUsername := credentialMAC(usernameKey, auth.Username)
	expectedPassword := credentialMAC(passwordKey, auth.Password)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		usernameMatches := subtle.ConstantTimeCompare(credentialMAC(usernameKey, username), expectedUsername)
		passwordMatches := subtle.ConstantTimeCompare(credentialMAC(passwordKey, password), expectedPassword)
		if !ok || usernameMatches&passwordMatches != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="kafka-connect-healer", charset="UTF-8"`)
			w.Header().Set("Cache-Control", "no-store")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func credentialMAC(key []byte, credential string) []byte {
	mac := hmac.New(sha512.New, key)
	mac.Write([]byte(credential))
	return mac.Sum(nil)
}
