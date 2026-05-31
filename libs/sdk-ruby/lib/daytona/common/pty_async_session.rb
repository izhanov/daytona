# Copyright Daytona Platforms Inc.
# SPDX-License-Identifier: Apache-2.0

# frozen_string_literal: true

require 'async/http/endpoint'
require 'async/websocket/client'

module Daytona
  # Config / factory for an async PTY session.
  #
  # Long-lived, immutable: returned by Process#create_pty_async_session and
  # safe to keep around, pass between fibers, or open multiple times. Each
  # #open call establishes a fresh WebSocket and yields a new PtyAsyncHandle.
  class PtyAsyncSession
    # @return [String] PTY session ID on the server
    attr_reader :id

    # @param id [String]
    # @param uri [URI] Preview URI (scheme will be coerced to ws/wss)
    # @param headers [Hash{String=>String}]
    def initialize(id:, uri:, headers:)
      @id      = id
      @uri     = uri
      @headers = headers
      @endpoint = endpoint
    end

    # Open a WebSocket connection to the PTY session and yield a runtime handle.
    #
    # The handle is valid only inside the block; on return (or exception) the
    # connection is closed and reader/writer fibers are stopped.
    #
    # @yieldparam handle [PtyAsyncHandle]
    def open(&block) # rubocop:disable Metrics/MethodLength
      ::Async::WebSocket::Client.connect(endpoint, headers: @headers) do |connection|
        handle = PtyAsyncHandle.new(connection, session_id: @id)
        handle.send(:start)
        begin
          block.call(handle)
        ensure
          handle.send(:stop)
        end
      end
    end

    private

    def endpoint
      uri = @uri.dup
      uri.scheme = uri.scheme == 'https' ? 'wss' : 'ws'
      uri.path = "/process/pty/#{@id}/connect"
      ::Async::HTTP::Endpoint.parse(uri.to_s, alpn_protocols: ::Async::HTTP::Protocol::HTTP11.names)
    end
  end
end
