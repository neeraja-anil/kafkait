package dev.kafkait.group;

import java.io.IOException;

/** This consumer is out of date: it was removed from its group, or the partition now belongs to another one. */
public final class StaleMemberException extends IOException {

    public StaleMemberException(String message) {
        super(message);
    }
}
