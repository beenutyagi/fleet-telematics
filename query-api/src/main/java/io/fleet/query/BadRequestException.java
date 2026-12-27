package io.fleet.query;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

class BadRequestException extends ResponseStatusException {

    BadRequestException(String message) {
        super(HttpStatus.BAD_REQUEST, message);
    }
}
