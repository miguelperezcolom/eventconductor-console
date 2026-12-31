package io.mateu.ecconsole.ui;

import io.mateu.uidl.UserFacingException;
import java.util.function.Supplier;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.server.ResponseStatusException;

/** A refusal is told with its reason, instead of as a fault of the console. */
final class Refusals {
    private Refusals() {}

    static <T> T told(Supplier<T> what) {
        try { return what.get(); }
        catch (ResponseStatusException e) {
            throw new UserFacingException(e.getStatusCode() == HttpStatus.FORBIDDEN ? "Not allowed" : e.getStatusCode() == HttpStatus.BAD_REQUEST ? "Not done" : "Not found", e.getReason() == null ? "No such process" : e.getReason());
        }
    }

    static Authentication caller() { return SecurityContextHolder.getContext().getAuthentication(); }
}
