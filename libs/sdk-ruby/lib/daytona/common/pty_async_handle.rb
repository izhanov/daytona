# Copyright Daytona Platforms Inc.
# SPDX-License-Identifier: Apache-2.0

# frozen_string_literal: true

require 'async'
require 'async/queue'
require 'async/condition'
require 'json'

module Daytona
  # Runtime handle for an async PTY session.
  #
  # Lives only inside a PtyAsyncSession#open block. Holds the active WebSocket
  # connection plus reader/writer fibers and status machine. A fresh instance is
  # created on every #open call, so state never leaks between connections.
  class PtyAsyncHandle
    # @return [String] PTY session ID on the server
    attr_reader :session_id

    # @return [Integer, nil] Exit code of the PTY process (if terminated)
    attr_reader :exit_code

    # @return [String, nil] Error message if the PTY failed
    attr_reader :error

    # @return [Symbol] Current status (see Status module)
    attr_reader :status

    # Internal — instances are created by PtyAsyncSession#open.
    #
    # @param connection [Async::WebSocket::Client::Connection]
    # @param session_id [String]
    def initialize(connection, session_id:)
      @connection      = connection
      @session_id      = session_id
      @status          = Status::INIT
      @exit_code       = nil
      @error           = nil
      @ever_connected  = false
      @status_changed  = ::Async::Condition.new
      @data_queue      = ::Async::Queue.new
      @outbox          = ::Async::Queue.new
    end

    # Block until the PTY server sends a `control{status:connected}` frame.
    #
    # @param timeout [Float]
    # @raise [Daytona::Sdk::Error] on timeout, server error, or premature close
    def wait_for_connection(timeout: DEFAULT_TIMEOUT)
      return if @ever_connected

      ::Async::Task.current.with_timeout(timeout) do
        @status_changed.wait until @status != Status::INIT
      end

      return if @ever_connected
      raise Sdk::Error, "PTY connection error: #{@error}" if @status == Status::ERROR

      raise Sdk::Error, 'PTY closed before ready'
    rescue ::Async::TimeoutError
      raise Sdk::Error, 'PTY connection timeout'
    end

    # Enqueue input to be written to the PTY. Returns immediately.
    #
    # @param input [String]
    def send_input(input)
      raise Sdk::Error, 'PTY session not connected' unless @status == Status::CONNECTED

      @outbox.enqueue(input)
    end

    # Yield each output chunk until the PTY closes.
    #
    # @yieldparam chunk [String]
    def each
      return unless block_given?

      while (data = @data_queue.dequeue)
        yield data
      end
    end

    # Block until the PTY reaches a terminal state (closed or error).
    #
    # @param timeout [Float, nil]
    # @return [Daytona::PtyResult]
    def wait(timeout: nil)
      return result if terminal?

      if timeout
        ::Async::Task.current.with_timeout(timeout) { @status_changed.wait until terminal? }
      else
        @status_changed.wait until terminal?
      end

      result
    rescue ::Async::TimeoutError
      PtyResult.new(exit_code: nil, error: 'wait timeout')
    end

    # Close the underlying WebSocket. Safe to call from anywhere.
    def disconnect
      @outbox.close
      @connection.close
    rescue StandardError
      nil
    end

    # Internal — called by PtyAsyncSession#open to spawn reader/writer fibers.
    def start
      task = ::Async::Task.current
      @reader_task = task.async { run_reader_loop }
      @writer_task = task.async { run_writer_loop }
    end

    # Internal — called by PtyAsyncSession#open ensure block.
    def stop
      @outbox.close
      @writer_task&.wait
      @reader_task&.wait
    rescue StandardError
      nil
    end

    private

    def result
      PtyResult.new(exit_code: @exit_code, error: @error)
    end

    def terminal?
      @status == Status::CLOSED || @status == Status::ERROR
    end

    def run_reader_loop
      while (message = @connection.read)
        dispatch(message.buffer)
      end
    rescue ::Protocol::WebSocket::ClosedError => e
      parse_close_payload(e.message)
    ensure
      transition(Status::CLOSED) unless terminal?
      @data_queue.close
    end

    def run_writer_loop
      while (input = @outbox.dequeue)
        @connection.write(input)
        @connection.flush
      end
    rescue StandardError
      nil
    end

    def dispatch(buffer)
      return @data_queue.enqueue(buffer) unless (control = control_message(buffer))

      case control[:status]
      when CONTROL_CONNECTED
        transition(Status::CONNECTED)
      when CONTROL_ERROR
        @error = control[:error] || 'Unknown error'
        transition(Status::ERROR)
      when CONTROL_EXIT
        @exit_code = control[:exitCode]
        @error     = control[:exitReason]
        transition(Status::CLOSED)
      else
        @data_queue.enqueue(buffer)
      end
    end

    def control_message(buffer)
      data = JSON.parse(buffer, symbolize_names: true)
      return nil unless data.is_a?(Hash) && data[:type] == CONTROL_TYPE

      data
    rescue JSON::ParserError, TypeError
      nil
    end

    def parse_close_payload(payload)
      data = JSON.parse(payload, symbolize_names: true)
      @exit_code = data[:exitCode]
      @error     = data[:exitReason]
    rescue JSON::ParserError, TypeError
      nil
    end

    def transition(new_status)
      return if @status == new_status

      @status = new_status
      @ever_connected = true if new_status == Status::CONNECTED
      @status_changed.signal
      shutdown_io if terminal?
    end

    def shutdown_io
      @outbox.close
      @connection.close
    rescue StandardError
      nil
    end

    DEFAULT_TIMEOUT    = 10.0
    CONTROL_TYPE       = 'control'
    CONTROL_CONNECTED  = 'connected'
    CONTROL_ERROR      = 'error'
    CONTROL_EXIT       = 'exit'

    private_constant :DEFAULT_TIMEOUT, :CONTROL_TYPE,
                     :CONTROL_CONNECTED, :CONTROL_ERROR, :CONTROL_EXIT

    module Status
      ALL = [
        INIT      = :init,
        CONNECTED = :connected,
        CLOSED    = :closed,
        ERROR     = :error
      ].freeze
    end
  end
end
