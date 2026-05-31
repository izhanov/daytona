# Copyright Daytona Platforms Inc.
# SPDX-License-Identifier: Apache-2.0

# frozen_string_literal: true

require 'async'
require 'async/queue'
require 'protocol/websocket'

RSpec.describe Daytona::PtyAsyncHandle do
  FakeMessage = Struct.new(:buffer)

  # Stands in for Async::WebSocket::Client::Connection inside the reader/writer
  # loops. #read blocks until something is enqueued; #close unblocks it.
  class FakeAsyncConnection
    attr_reader :sent

    def initialize
      @sent = []
      @inbox = ::Async::Queue.new
      @closed = false
    end

    def emit_text(buffer)
      @inbox.enqueue(FakeMessage.new(buffer))
    end

    def emit_closed_error(payload)
      @inbox.enqueue(::Protocol::WebSocket::ClosedError.new(payload))
    end

    def read
      item = @inbox.dequeue
      raise item if item.is_a?(Exception)

      item
    end

    def write(data)
      @sent << data
    end

    def flush; end

    def close
      @closed = true
      @inbox.enqueue(nil)
    end

    def closed? = @closed
  end

  let(:connection) { FakeAsyncConnection.new }

  def build_handle
    handle = described_class.new(connection, session_id: 'pty-1')
    handle.send(:start)
    handle
  end

  def control(status:, **extra)
    JSON.dump({ type: 'control', status: status }.merge(extra))
  end

  describe '#initialize' do
    it 'starts in INIT status with no exit info' do
      handle = described_class.new(connection, session_id: 'pty-1')

      expect(handle.session_id).to eq('pty-1')
      expect(handle.status).to eq(:init)
      expect(handle.exit_code).to be_nil
      expect(handle.error).to be_nil
    end
  end

  describe '#wait_for_connection' do
    it 'returns once the server sends control(connected)' do
      Sync do |task|
        handle = build_handle
        task.async do
          connection.emit_text(control(status: 'connected'))
        end

        expect { handle.wait_for_connection(timeout: 1.0) }.not_to raise_error
        expect(handle.status).to eq(:connected)

        connection.close
      end
    end

    it 'raises on control(error)' do
      Sync do |task|
        handle = build_handle
        task.async do
          connection.emit_text(control(status: 'error', error: 'bad auth'))
        end

        expect { handle.wait_for_connection(timeout: 1.0) }
          .to raise_error(Daytona::Sdk::Error, /bad auth/)

        connection.close
      end
    end

    it 'raises when the connection closes before connected' do
      Sync do |task|
        handle = build_handle
        task.async { connection.close }

        expect { handle.wait_for_connection(timeout: 1.0) }
          .to raise_error(Daytona::Sdk::Error, /closed before ready/)
      end
    end

    it 'raises Sdk::Error on timeout' do
      Sync do
        handle = build_handle

        expect { handle.wait_for_connection(timeout: 0.05) }
          .to raise_error(Daytona::Sdk::Error, /timeout/)

        connection.close
      end
    end

    it 'is idempotent once connected' do
      Sync do |task|
        handle = build_handle
        task.async { connection.emit_text(control(status: 'connected')) }
        handle.wait_for_connection(timeout: 1.0)

        expect { handle.wait_for_connection(timeout: 0.01) }.not_to raise_error

        connection.close
      end
    end
  end

  describe '#send_input' do
    it 'enqueues input that the writer task forwards to the connection' do
      Sync do |task|
        handle = build_handle
        task.async { connection.emit_text(control(status: 'connected')) }
        handle.wait_for_connection(timeout: 1.0)

        handle.send_input("ls\n")
        handle.send_input("pwd\n")
        # Yield so the writer fiber drains the outbox.
        task.yield

        expect(connection.sent).to eq(["ls\n", "pwd\n"])

        connection.close
      end
    end

    it 'raises when the handle is not connected yet' do
      Sync do
        handle = build_handle

        expect { handle.send_input('x') }
          .to raise_error(Daytona::Sdk::Error, /not connected/)

        connection.close
      end
    end
  end

  describe '#each' do
    it 'yields non-control buffers until the connection closes' do
      Sync do |task|
        handle = build_handle
        chunks = []

        task.async do
          connection.emit_text(control(status: 'connected'))
          connection.emit_text('chunk-1')
          connection.emit_text('chunk-2')
          connection.emit_text(control(status: 'exit', exitCode: 0))
        end

        handle.each { |c| chunks << c }

        expect(chunks).to eq(%w[chunk-1 chunk-2])
      end
    end
  end

  describe '#wait' do
    it 'returns the exit code and reason from control(exit)' do
      Sync do |task|
        handle = build_handle
        task.async do
          connection.emit_text(control(status: 'connected'))
          connection.emit_text(control(status: 'exit', exitCode: 7, exitReason: 'terminated'))
        end
        handle.wait_for_connection(timeout: 1.0)

        result = handle.wait(timeout: 1.0)

        expect(result.exit_code).to eq(7)
        expect(result.error).to eq('terminated')
        expect(handle.status).to eq(:closed)
      end
    end

    it 'returns immediately if already terminal' do
      Sync do |task|
        handle = build_handle
        task.async do
          connection.emit_text(control(status: 'connected'))
          connection.emit_text(control(status: 'exit', exitCode: 0))
        end
        handle.wait_for_connection(timeout: 1.0)
        handle.wait(timeout: 1.0)

        result = handle.wait(timeout: 0.01)

        expect(result.exit_code).to eq(0)
      end
    end

    it 'returns a "wait timeout" PtyResult when the timeout expires' do
      Sync do |task|
        handle = build_handle
        task.async { connection.emit_text(control(status: 'connected')) }
        handle.wait_for_connection(timeout: 1.0)

        result = handle.wait(timeout: 0.05)

        expect(result.exit_code).to be_nil
        expect(result.error).to eq('wait timeout')

        connection.close
      end
    end

    it 'parses exit info from a ClosedError payload' do
      Sync do |task|
        handle = build_handle
        task.async do
          connection.emit_text(control(status: 'connected'))
          connection.emit_closed_error(JSON.dump(exitCode: 137, exitReason: 'killed'))
        end
        handle.wait_for_connection(timeout: 1.0)

        result = handle.wait(timeout: 1.0)

        expect(result.exit_code).to eq(137)
        expect(result.error).to eq('killed')
      end
    end
  end

  describe 'control message parsing' do
    it 'forwards non-JSON buffers as data, not control' do
      Sync do |task|
        handle = build_handle
        chunks = []

        task.async do
          connection.emit_text(control(status: 'connected'))
          connection.emit_text('not json at all')
          connection.emit_text('{"type":"other","status":"connected"}') # wrong type field
          connection.emit_text(control(status: 'exit', exitCode: 0))
        end

        handle.each { |c| chunks << c }

        expect(chunks).to eq(['not json at all', '{"type":"other","status":"connected"}'])
      end
    end
  end
end
