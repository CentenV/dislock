package dev.centen.dislock.api;

/** Body of every error response: a stable machine-readable code and a human-readable message. */
public record ErrorBody(String error, String message) {
}
