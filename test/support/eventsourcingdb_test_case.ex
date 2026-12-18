defmodule Commanded.EventStore.EventSourcingDBTestCase do
  use ExUnit.CaseTemplate

  alias EventSourcingDB.TestContainer

  # The server image and the hex SDK have separate version series. The SDK
  # is 2.5.x while the newest server image is 1.3.0. The SDK declares no
  # supported server version, it probes the API at runtime (v1 up to server
  # 1.2, v2 since 1.3), so the tag cannot be derived from the dependency
  # version. Pinned to the newest server because the SDK default `latest`
  # moves independently of this repo and broke CI when it advanced to 1.3.0.
  @esdb_image_tag "1.3.0"

  setup do
    start()
  end

  def start_event_store(config \\ []) do
    %{event_store_meta: event_store_meta} = start(config)

    {:ok, event_store_meta}
  end

  defp start(config \\ []) do
    {:ok, container} =
      Testcontainers.start_container(
        TestContainer.new()
        |> TestContainer.with_image_tag(@esdb_image_tag)
      )

    wait_for_esdb_ready(container)

    unique_prefix = Commanded.UUID.uuid4()
    stream_prefix = "test/#{unique_prefix}/"

    config =
      Keyword.merge(
        [
          stream_prefix: stream_prefix,
          source: "https://commanded.app",
          client: [
            base_url: TestContainer.get_base_url(container),
            api_token: TestContainer.get_api_token(container)
          ]
        ],
        config
      )

    {:ok, child_spec, event_store_meta} =
      Commanded.EventStore.Adapters.EventSourcingDB.child_spec(EventSourcingDBApplication, config)

    for child <- child_spec do
      start_supervised!(child)
    end

    client = event_store_meta.client

    on_exit(fn ->
      Testcontainers.stop_container(container.container_id)
    end)

    %{
      event_store_meta: event_store_meta,
      container: container,
      client: client
    }
  end

  defp wait_for_esdb_ready(container, retries \\ 90) do
    base_url = TestContainer.get_base_url(container)
    api_token = TestContainer.get_api_token(container)
    client = EventSourcingDB.Client.new(base_url: base_url, api_token: api_token)

    case EventSourcingDB.ping(client) do
      :ok ->
        :ok

      _ when retries > 0 ->
        :timer.sleep(3000)
        wait_for_esdb_ready(container, retries - 1)

      _ ->
        raise "EventSourcingDB container failed to become ready after retries"
    end
  end
end
