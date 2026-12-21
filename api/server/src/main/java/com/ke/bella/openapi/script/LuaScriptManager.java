package com.ke.bella.openapi.script;

import com.alicp.jetcache.Cache;
import com.alicp.jetcache.CacheManager;
import com.alicp.jetcache.anno.CacheType;
import com.alicp.jetcache.anno.Cached;
import com.alicp.jetcache.template.QuickConfig;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class LuaScriptManager {
    private static final String luaDir = "classpath:/lua/";
    private static final String luaScriptsKey = "luaScripts:";
    @Autowired
    private RedissonClient redissonClient;
    @Autowired
    private CacheManager cacheManager;
    @Autowired
    private ResourceLoader resourceLoader;

    private final ConcurrentMap<String, String> localFallbackCache = new ConcurrentHashMap<>();

    public LuaScriptManager() {
    }

    public LuaScriptManager(RedissonClient redissonClient, ResourceLoader resourceLoader, CacheManager cacheManager) {
        this.redissonClient = redissonClient;
        this.resourceLoader = resourceLoader;
        this.cacheManager = cacheManager;
    }

    @PostConstruct
    public void init() throws IOException {
        QuickConfig config = QuickConfig.newBuilder(luaScriptsKey)
                .expire(Duration.ofDays(3650))
                .localExpire(Duration.ofMinutes(5))
                .cacheNullValue(true)
                .cacheType(CacheType.BOTH)
                .localLimit(100)
                .penetrationProtect(false)
                .build();
        cacheManager.getOrCreateCache(config);
    }

    private String doLoad(String fileName, String defaultName) throws IOException {
        Resource resource = resourceLoader.getResource(luaDir + fileName);
        if(!resource.exists() && StringUtils.isNotEmpty(defaultName)) {
            resource = resourceLoader.getResource(luaDir + defaultName);
        }
        try (InputStream inputStream = resource.getInputStream()) {
            String scriptContent = IOUtils.toString(inputStream, StandardCharsets.UTF_8);
            return redissonClient.getScript(StringCodec.INSTANCE).scriptLoad(scriptContent);
        }
    }

    @Cached(name = luaScriptsKey, key = "#scriptName")
    public String getScriptSha(String scriptName, String defaultName) throws IOException {
        String defaultFile = StringUtils.isNotEmpty(defaultName) ? defaultName + ".lua" : null;
        if(cacheManager == null) {
            String cached = localFallbackCache.get(scriptName);
            if(StringUtils.isNotBlank(cached)) {
                return cached;
            }
            String sha = doLoad(scriptName + ".lua", defaultFile);
            if(StringUtils.isNotBlank(sha)) {
                localFallbackCache.put(scriptName, sha);
            }
            return sha;
        }
        return doLoad(scriptName + ".lua", defaultFile);
    }

    public String reloadScript(String scriptName, String defaultName) throws IOException {
        String defaultFile = StringUtils.isNotEmpty(defaultName) ? defaultName + ".lua" : null;
        String sha = doLoad(scriptName + ".lua", defaultFile);
        if(cacheManager != null) {
            Cache<Object, Object> cache = cacheManager.getCache(luaScriptsKey);
            if(cache != null) {
                cache.put(scriptName, sha);
            }
        } else if(StringUtils.isNotBlank(sha)) {
            localFallbackCache.put(scriptName, sha);
        }
        return sha;
    }
}
