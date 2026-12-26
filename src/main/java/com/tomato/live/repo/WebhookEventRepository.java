package com.tomato.live.repo;

import com.tomato.live.model.WebhookEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface WebhookEventRepository extends JpaRepository<WebhookEventEntity, String> {}
