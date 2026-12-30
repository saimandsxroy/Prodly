package com.cloudforge.controlplane.repository;

import com.cloudforge.controlplane.domain.UserEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface UserRepository extends JpaRepository<UserEntity, UUID> {

    Optional<UserEntity> findByGithubId(long githubId);

    Optional<UserEntity> findByLogin(String login);
}
