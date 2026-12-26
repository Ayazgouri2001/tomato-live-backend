package com.tomato.live.core;

import com.tomato.live.model.Role;

public record ActorPrincipal(String actorId, Role role, int capacity) {}
