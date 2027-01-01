package io.mwone.core.plugin;

/**
 * Input passed to {@link SimPlugin#plan(PlanRequest)}.
 *
 * @param portOffset global offset added to every base port ({@code sim.port-offset})
 */
public record PlanRequest(int portOffset) {
}