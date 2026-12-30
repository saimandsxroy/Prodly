package com.cloudforge.controlplane.domain;

/**
 * Thrown when a requested domain resource (project, deployment, worker) does not exist.
 */
public class ResourceNotFoundException extends RuntimeException {

    public ResourceNotFoundException(String message) {
        super(message);
    }
}
