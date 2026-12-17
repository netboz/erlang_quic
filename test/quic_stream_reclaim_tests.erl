%%% -*- erlang -*-
%%%
%%% Regression for #152: fully-closed streams must be reclaimed from the
%%% connection's stream map, not accumulate for the life of the connection.

-module(quic_stream_reclaim_tests).

-include_lib("eunit/include/eunit.hrl").

%% Keep every previous stream open. New MAX_STREAMS credit must unblock
%% the next open without a FIN, a second connection or a readiness poll.
live_stream_credit_test() ->
    {ok, #{name := Name, port := Port} = Srv} = quic_test_echo_server:start(#{
        max_streams_bidi => 1,
        max_streams_uni => 0
    }),
    try
        {ok, Conn} = quic:connect("127.0.0.1", Port, quic_test_echo_server:client_opts(), self()),
        try
            receive
                {quic, Conn, {connected, _}} -> ok
            after 5000 -> error(no_connection)
            end,
            {ok, First} = quic:open_stream(Conn),
            echo(Conn, First),
            {ok, Pids} = quic:get_server_connections(Name),
            [Server] = lists:usort(Pids),
            ?assertEqual({error, stream_limit}, quic:open_stream(Conn)),
            ?assertEqual({error, stream_limit}, quic:open_unidirectional_stream(Conn)),
            ?assertEqual(
                {error, badarg},
                quic:setopts(Server, [{max_streams_bidi, 42}, {max_streams_uni, -1}])
            ),
            ?assertEqual(
                {error, badarg}, quic:setopts(Server, [{max_streams_bidi, (1 bsl 60) + 1}])
            ),
            ok = quic:setopts(Server, [{max_streams_bidi, 2}, {max_streams_uni, 1}]),
            await_credit(Conn, bidi, 2),
            await_credit(Conn, uni, 1),
            {ok, Second} = quic:open_stream(Conn),
            {ok, _} = quic:open_unidirectional_stream(Conn),
            ok = quic:setopts(Server, [{max_streams_bidi, 1}, {max_streams_bidi, 2}]),
            echo(Conn, Second),
            ?assertEqual({error, stream_limit}, quic:open_stream(Conn)),
            ok = quic:setopts(Server, [{max_streams_bidi, 3}]),
            await_credit(Conn, bidi, 3),
            {ok, Third} = quic:open_stream(Conn),
            echo(Conn, Third),
            echo(Conn, First)
        after
            quic:safe_close(Conn)
        end
    after
        quic_test_echo_server:stop(Srv)
    end.

echo(Conn, Sid) ->
    ok = quic:send_data(Conn, Sid, <<"ready">>, false),
    receive
        {quic, Conn, {stream_data, Sid, <<"ready">>, false}} -> ok
    after 5000 -> error({no_echo, Sid})
    end.

await_credit(Conn, Direction, Expected) ->
    receive
        {quic, Conn, {streams_available, Direction, Count}} -> ?assertEqual(Expected, Count)
    after 5000 -> error({no_credit, Direction})
    end.

%% After a graceful FIN-close on both directions, the connection's stream
%% map returns to ~empty instead of growing one entry per stream.
reclaim_after_fin_test_() ->
    {timeout, 60, fun reclaim_after_fin/0}.

reclaim_after_fin() ->
    {ok, Srv} = quic_test_echo_server:start(#{
        max_data => 64 * 1024 * 1024,
        max_streams_bidi => 200
    }),
    try
        #{port := Port} = Srv,
        {ok, Conn} = quic:connect("127.0.0.1", Port, quic_test_echo_server:client_opts(), self()),
        receive
            {quic, Conn, {connected, _}} -> ok
        after 5000 -> ?assert(false)
        end,
        N = 50,
        Sids = [open_and_finish(Conn) || _ <- lists:seq(1, N)],
        %% Each stream echoes the payload back with FIN; drain those so the
        %% client's receive side also reaches its terminal state.
        ok = drain_fins(Conn, lists:sort(Sids), 30000),
        %% Both directions are now terminal on the client, so the stream map
        %% must have been reclaimed back down (not stuck at N).
        ?assert(wait_streams_below(Conn, 5, 10000)),
        quic:safe_close(Conn)
    after
        quic_test_echo_server:stop(Srv)
    end.

open_and_finish(Conn) ->
    {ok, Sid} = quic:open_stream(Conn),
    ok = quic:send_data(Conn, Sid, <<"hello-152">>, true),
    Sid.

drain_fins(_Conn, [], _Timeout) ->
    ok;
drain_fins(Conn, Pending, Timeout) ->
    receive
        {quic, Conn, {stream_data, Sid, _Data, true}} ->
            drain_fins(Conn, lists:delete(Sid, Pending), Timeout);
        {quic, Conn, _Other} ->
            drain_fins(Conn, Pending, Timeout)
    after Timeout ->
        error({fins_not_received, Pending})
    end.

wait_streams_below(Conn, Threshold, Timeout) when Timeout =< 0 ->
    stream_count(Conn) =< Threshold;
wait_streams_below(Conn, Threshold, Timeout) ->
    case stream_count(Conn) =< Threshold of
        true ->
            true;
        false ->
            timer:sleep(100),
            wait_streams_below(Conn, Threshold, Timeout - 100)
    end.

stream_count(Conn) ->
    {_StateName, Map} = gen_statem:call(Conn, get_state),
    maps:get(streams, Map).
