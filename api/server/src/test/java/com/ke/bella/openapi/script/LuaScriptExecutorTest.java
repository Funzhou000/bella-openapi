package com.ke.bella.openapi.script;

import org.junit.Before;
import org.junit.Test;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * LuaScriptExecutor 兼容性与 NOSCRIPT 自动重载单元测试。
 */
public class LuaScriptExecutorTest {

    private RedissonClient redissonClient;
    private LuaScriptManager luaScriptManager;
    private RScript stringScript;
    private RScript defaultScript;
    private LuaScriptExecutor executor;

    @Before
    public void setUp() {
        redissonClient = mock(RedissonClient.class);
        luaScriptManager = mock(LuaScriptManager.class);
        stringScript = mock(RScript.class);
        defaultScript = mock(RScript.class);
        when(redissonClient.getScript(StringCodec.INSTANCE)).thenReturn(stringScript);
        when(redissonClient.getScript()).thenReturn(defaultScript);
        executor = new LuaScriptExecutor(redissonClient, luaScriptManager);
    }

    @Test
    public void testExecuteMulti_UsesStringCodecMultiAndConvertsArgsToStrings() throws Exception {
        List<Object> keys = Collections.singletonList("quota:{q:0}:2026-12:bal:ak-1");
        List<Object> args = Arrays.asList(100L, true, null, "OK");
        List<Object> expected = Arrays.asList("OK", "100");

        when(luaScriptManager.getScriptSha("quota/freeze", null)).thenReturn("sha-freeze-1");
        doReturn(expected).when(stringScript).evalSha(
                eq(RScript.Mode.READ_WRITE),
                eq("sha-freeze-1"),
                eq(RScript.ReturnType.MULTI),
                eq(keys),
                eq("100"), eq("true"), eq(""), eq("OK"));

        List<Object> actual = executor.executeMulti("/freeze", ScriptType.quota, keys, args);

        assertEquals(expected, actual);
        verify(redissonClient).getScript(StringCodec.INSTANCE);
        verify(redissonClient, never()).getScript();
        verify(luaScriptManager).getScriptSha("quota/freeze", null);
        verify(luaScriptManager, never()).reloadScript("quota/freeze", null);
    }

    @Test
    public void testExecuteMulti_NoScriptReloadsAndRetriesOnce() throws Exception {
        List<Object> keys = Collections.singletonList("quota:{q:0}:2026-12:bal:ak-1");
        List<Object> args = Collections.singletonList(50L);
        List<Object> expected = Collections.singletonList("OK");

        when(luaScriptManager.getScriptSha("quota/freeze", null)).thenReturn("sha-stale");
        when(luaScriptManager.reloadScript("quota/freeze", null)).thenReturn("sha-reloaded");
        doThrow(new RedisException("NOSCRIPT No matching script. Please use EVAL."))
                .when(stringScript).evalSha(
                        eq(RScript.Mode.READ_WRITE),
                        eq("sha-stale"),
                        eq(RScript.ReturnType.MULTI),
                        eq(keys),
                        eq("50"));
        doReturn(expected).when(stringScript).evalSha(
                eq(RScript.Mode.READ_WRITE),
                eq("sha-reloaded"),
                eq(RScript.ReturnType.MULTI),
                eq(keys),
                eq("50"));

        List<Object> actual = executor.executeMulti("/freeze", ScriptType.quota, keys, args);

        assertEquals(expected, actual);
        verify(luaScriptManager, times(1)).reloadScript("quota/freeze", null);
        verify(stringScript, times(1)).evalSha(
                eq(RScript.Mode.READ_WRITE), eq("sha-stale"), eq(RScript.ReturnType.MULTI), eq(keys), eq("50"));
        verify(stringScript, times(1)).evalSha(
                eq(RScript.Mode.READ_WRITE), eq("sha-reloaded"), eq(RScript.ReturnType.MULTI), eq(keys), eq("50"));
    }

    @Test
    public void testExecuteMulti_RepeatedNoScriptDoesNotLoop() throws Exception {
        List<Object> keys = Collections.singletonList("quota:{q:0}:2026-12:bal:ak-1");
        List<Object> args = Collections.singletonList(50L);
        RedisException secondFailure = new RedisException("NOSCRIPT still missing after reload");

        when(luaScriptManager.getScriptSha("quota/freeze", null)).thenReturn("sha-stale");
        when(luaScriptManager.reloadScript("quota/freeze", null)).thenReturn("sha-reloaded");
        doThrow(new RedisException("NOSCRIPT No matching script."))
                .when(stringScript).evalSha(
                        eq(RScript.Mode.READ_WRITE),
                        eq("sha-stale"),
                        eq(RScript.ReturnType.MULTI),
                        eq(keys),
                        eq("50"));
        doThrow(secondFailure)
                .when(stringScript).evalSha(
                        eq(RScript.Mode.READ_WRITE),
                        eq("sha-reloaded"),
                        eq(RScript.ReturnType.MULTI),
                        eq(keys),
                        eq("50"));

        try {
            executor.executeMulti("/freeze", ScriptType.quota, keys, args);
            fail("Expected RedisException");
        } catch (RedisException caught) {
            assertSame(secondFailure, caught);
        }
        verify(luaScriptManager, times(1)).reloadScript("quota/freeze", null);
    }

    @Test
    public void testExecuteMulti_NonNoScriptErrorPropagatesWithoutReload() throws Exception {
        List<Object> keys = Collections.singletonList("quota:{q:0}:2026-12:bal:ak-1");
        List<Object> args = Collections.singletonList(50L);
        RedisException crossSlotError = new RedisException("CROSSSLOT Keys in request don't hash to the same slot");

        when(luaScriptManager.getScriptSha("quota/freeze", null)).thenReturn("sha-ok");
        doThrow(crossSlotError).when(stringScript).evalSha(
                eq(RScript.Mode.READ_WRITE),
                eq("sha-ok"),
                eq(RScript.ReturnType.MULTI),
                eq(keys),
                eq("50"));

        try {
            executor.executeMulti("/freeze", ScriptType.quota, keys, args);
            fail("Expected RedisException");
        } catch (RedisException caught) {
            assertSame(crossSlotError, caught);
        }
        verify(luaScriptManager, never()).reloadScript("quota/freeze", null);
    }

    @Test
    public void testLegacyFourArgExecute_UnchangedBehavior() throws Exception {
        List<Object> keys = Collections.singletonList("bella-qps:ak-1");
        List<Object> args = Arrays.asList(10, 123456L);
        List<Object> expected = Arrays.asList(1L, 1L);

        when(luaScriptManager.getScriptSha("limiter/qps", "limiter/default")).thenReturn("sha-qps");
        doReturn(expected).when(defaultScript).evalSha(
                eq(RScript.Mode.READ_WRITE),
                eq("sha-qps"),
                eq(RScript.ReturnType.VALUE),
                eq(keys),
                eq(10), eq(123456L));

        Object actual = executor.execute("/qps", ScriptType.limiter, keys, args);

        assertEquals(expected, actual);
        verify(redissonClient).getScript();
        verify(redissonClient, never()).getScript(StringCodec.INSTANCE);
        verify(luaScriptManager).getScriptSha("limiter/qps", "limiter/default");
    }
}
