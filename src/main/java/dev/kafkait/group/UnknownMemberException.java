package dev.kafkait.group;

import java.io.IOException;

/** The server doesn't know this group member, usually because it was silent for too long. It should join again. */
public final class UnknownMemberException extends IOException {

    public UnknownMemberException(String message) {
        super(message);
    }
}
