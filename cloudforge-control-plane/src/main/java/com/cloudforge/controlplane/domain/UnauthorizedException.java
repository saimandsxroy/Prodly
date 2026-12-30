package com.cloudforge.controlplane.domain;

/**
 * Thrown when authentication credentials or OAuth state checks fail.
 */
public class UnauthorizedException extends RuntimeException {

    public UnauthorizedException(String message) {
        super(message);
    }
}
