package com.ke.bella.openapi.script;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.redisson.client.codec.Codec;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;

@Slf4j
@Component
public class LuaScriptExecutor {
    @Autowired
    private RedissonClient redissonClient;
    @Autowired
    private LuaScriptManager luaScriptManager;

    public LuaScriptExecutor() {
    }

    public LuaScriptExecutor(RedissonClient redissonClient, LuaScriptManager luaScriptManager) {
        this.redissonClient = redissonClient;
        this.luaScriptManager = luaScriptManager;
    }

    public Object execute(String fileName, ScriptType scriptType, List<Object> keys, List<Object> args) throws IOException {
        String scriptName = scriptType.getScriptName(fileName);
        String defaultName = scriptType.getScriptName("/default");
        String sha = luaScriptManager.getScriptSha(scriptName, defaultName);
        if(StringUtils.isBlank(sha)) {
            return null;
        }
        RScript rScript = redissonClient.getScript();
        return rScript.evalSha(RScript.Mode.READ_WRITE, sha, RScript.ReturnType.VALUE, keys, args.toArray());
    }

    public List<Object> executeMulti(String fileName, ScriptType scriptType, List<Object> keys, List<Object> args) throws IOException {
        return execute(fileName, scriptType, RScript.ReturnType.MULTI, StringCodec.INSTANCE, keys, args);
    }

    public <T> T execute(String fileName, ScriptType scriptType, RScript.ReturnType returnType,
            Codec codec, List<Object> keys, List<Object> args) throws IOException {
        String scriptName = scriptType.getScriptName(fileName);
        String defaultName = scriptType == ScriptType.quota ? null : scriptType.getScriptName("/default");
        String sha = luaScriptManager.getScriptSha(scriptName, defaultName);
        if(StringUtils.isBlank(sha)) {
            return null;
        }

        Object[] rawArgs = normalizeArgs(codec, args);
        RScript rScript = (codec != null) ? redissonClient.getScript(codec) : redissonClient.getScript();
        try {
            return rScript.evalSha(RScript.Mode.READ_WRITE, sha, returnType, keys, rawArgs);
        } catch (RedisException e) {
            if(!isNoScriptException(e)) {
                throw e;
            }
            log.warn("Lua script SHA not found in Redis, reloading and retrying once: scriptName={}, sha={}", scriptName, sha);
            String reloadedSha = luaScriptManager.reloadScript(scriptName, defaultName);
            if(StringUtils.isBlank(reloadedSha)) {
                throw e;
            }
            return rScript.evalSha(RScript.Mode.READ_WRITE, reloadedSha, returnType, keys, rawArgs);
        }
    }

    private Object[] normalizeArgs(Codec codec, List<Object> args) {
        if(args == null || args.isEmpty()) {
            return new Object[0];
        }
        if(codec instanceof StringCodec) {
            Object[] stringArgs = new Object[args.size()];
            for (int i = 0; i < args.size(); i++) {
                Object arg = args.get(i);
                stringArgs[i] = arg == null ? "" : String.valueOf(arg);
            }
            return stringArgs;
        }
        return args.toArray();
    }

    private boolean isNoScriptException(Throwable error) {
        Throwable current = error;
        while (current != null) {
            String message = current.getMessage();
            if(message != null && message.contains("NOSCRIPT")) {
                return true;
            }
            Throwable cause = current.getCause();
            if(cause == current) {
                break;
            }
            current = cause;
        }
        return false;
    }
}
