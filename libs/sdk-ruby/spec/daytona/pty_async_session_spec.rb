# Copyright Daytona Platforms Inc.
# SPDX-License-Identifier: Apache-2.0

# frozen_string_literal: true

require 'uri'

RSpec.describe Daytona::PtyAsyncSession do
  let(:headers) { { 'X-Daytona-Preview-Token' => 'tok' } }

  describe '#initialize' do
    it 'exposes the session id' do
      session = described_class.new(id: 'pty-1', uri: URI.parse('https://x'), headers: headers)

      expect(session.id).to eq('pty-1')
    end
  end

  describe '#endpoint (private)' do
    it 'converts https → wss and sets the connect path' do
      session = described_class.new(
        id: 'pty-1',
        uri: URI.parse('https://proxy.example.com/some/preview'),
        headers: headers
      )

      endpoint = session.send(:endpoint)

      expect(endpoint.url.to_s).to eq('wss://proxy.example.com/process/pty/pty-1/connect')
    end

    it 'converts http → ws' do
      session = described_class.new(
        id: 'pty-2',
        uri: URI.parse('http://localhost:2280/'),
        headers: headers
      )

      endpoint = session.send(:endpoint)

      expect(endpoint.url.to_s).to start_with('ws://localhost:2280')
      expect(endpoint.url.to_s).to end_with('/process/pty/pty-2/connect')
    end

    it 'does not mutate the original URI' do
      uri = URI.parse('https://proxy.example.com/original/path')
      session = described_class.new(id: 'pty-1', uri: uri, headers: headers)

      session.send(:endpoint)
      session.send(:endpoint)

      expect(uri.path).to eq('/original/path')
      expect(uri.scheme).to eq('https')
    end
  end

  describe '#open' do
    it 'connects with the configured endpoint + headers and yields a connected handle' do
      session = described_class.new(
        id: 'pty-1',
        uri: URI.parse('https://proxy.example.com/'),
        headers: headers
      )

      fake_connection = instance_double(Async::WebSocket::Connection)
      yielded_handle = nil

      expect(Async::WebSocket::Client).to receive(:connect) do |endpoint, opts, &blk|
        expect(endpoint.url.to_s).to eq('wss://proxy.example.com/process/pty/pty-1/connect')
        expect(opts).to eq(headers: headers)
        # Hand the block a fake connection — handle#start/stop are no-ops here
        # because we stub the Async::Task interaction.
        blk.call(fake_connection)
      end

      allow_any_instance_of(Daytona::PtyAsyncHandle).to receive(:start)
      allow_any_instance_of(Daytona::PtyAsyncHandle).to receive(:stop)

      session.open { |h| yielded_handle = h }

      expect(yielded_handle).to be_a(Daytona::PtyAsyncHandle)
      expect(yielded_handle.session_id).to eq('pty-1')
    end

    it 'always calls stop, even if the block raises' do
      session = described_class.new(
        id: 'pty-1',
        uri: URI.parse('https://x/'),
        headers: headers
      )

      stop_calls = 0
      allow(Async::WebSocket::Client).to receive(:connect) do |_endpoint, _opts, &blk|
        blk.call(instance_double(Async::WebSocket::Connection))
      end
      allow_any_instance_of(Daytona::PtyAsyncHandle).to receive(:start)
      allow_any_instance_of(Daytona::PtyAsyncHandle).to receive(:stop) { stop_calls += 1 }

      expect { session.open { raise 'boom' } }.to raise_error(/boom/)
      expect(stop_calls).to eq(1)
    end
  end
end
