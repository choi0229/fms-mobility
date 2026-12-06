package com.fms.v2.global.config;

import com.fms.v2.domain.detection.lock.NoOpVehicleLock;
import com.fms.v2.domain.detection.lock.RedissonVehicleLock;
import com.fms.v2.domain.detection.lock.VehicleLock;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(LockProperties.class)
public class LockConfig {

    @Bean(destroyMethod = "shutdown")
    @ConditionalOnProperty(prefix = "v2.lock", name = "enabled", havingValue = "true")
    public RedissonClient redissonClient(LockProperties properties) {
        Config config = new Config();
        config.useSingleServer().setAddress(properties.redisAddress());
        return Redisson.create(config);
    }

    @Bean
    @ConditionalOnProperty(prefix = "v2.lock", name = "enabled", havingValue = "true")
    public VehicleLock redissonVehicleLock(RedissonClient redissonClient, LockProperties properties) {
        return new RedissonVehicleLock(redissonClient, properties.waitTime(), properties.leaseTime());
    }

    @Bean
    @ConditionalOnProperty(prefix = "v2.lock", name = "enabled", havingValue = "false", matchIfMissing = true)
    public VehicleLock noOpVehicleLock() {
        return new NoOpVehicleLock();
    }
}
