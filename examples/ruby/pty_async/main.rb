require 'daytona'
require 'securerandom'

config = Daytona::Config.new(api_key: ENV.fetch('DAYTONA_API_KEY'))
daytona = Daytona::Daytona.new(config)

sandbox = daytona.create(
  Daytona::CreateSandboxFromSnapshotParams.new(snapshot: 'daytonaio/sandbox:0.8.0')
)

begin
  pty_async_session = sandbox.process.create_pty_async_session(
    id: SecureRandom.hex(5),
    pty_size: Daytona::PtySize.new(cols: 120, rows: 30)
  )

  Async do |task|
    pty_async_session.open do |handle|
      handle.wait_for_connection(timeout: 5)

      task.async do
        handle.each { |chunk| print chunk }
      end

      handle.send_input("ls -la\n")
      handle.send_input("")
      handle.send_input("exit\n")

      result = handle.wait(timeout: 10)
      puts "\n--- PTY exited: code=#{result.exit_code.inspect} error=#{result.error.inspect} ---"
    end
  end
ensure
  sandbox&.delete
end
