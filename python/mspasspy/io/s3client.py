#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Prototype worker plugin for using dask on AWS to allow workers to
not have to instantiate an s3 client on each submit.   Modeled after
the mongodb worker plugin.

@author: pavlis
"""
import os
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock

import boto3
from contextlib import ExitStack
from botocore.config import Config
from botocore import UNSIGNED
from functools import lru_cache
from earthscope_sdk import EarthScopeClient
from earthscope_sdk.config.models import AuthFlowSettings, Tokens
from earthscope_sdk.config.settings import SdkSettings
from dask.distributed import WorkerPlugin, get_worker


def fetch_s3_client(
    parallel=True,
    session=None,
    session_config=None,
    worker_data_key="earthscope_s3client",
):
    """
    Generic tool to fetch s3 client access S3 data.

    This function provides a standard tool to get an s3 client efficiently
    in either a parallel (default) or serial operation.  It behaves
    totally differently depending on the value or the "parallel" argument.

    Case 1:  parallel == True (default)
    In this case the function assumes an instance of a versions of
    the S3Worker class (defined in this same module) has been pushed to
    all workers with the "register_plugin" method of the dask.distributed.Client.
    Different clients with different configurations can be loaded onto
    workers with different values of a key.  To have this function
    access an alternative to the default client run the functionw with
    an appropriate value for `worker_data_key` (see below for supported options).

    Case 2:  parallel==False
    Set the parallel argument False if you are using this function in
    a serial task.  If you are running serial and you do not set parallel
    False the function will raise a ValueError exception.  For efficiency
    serial client creation is cached using `functools.lru_cache`.  Otherwise
    every call would instantiate a new client from a Session object.
    Not as bad as starting from nothing but not zero either.   The cache
    approach makes subsequent access times tiny.

    :param parallel:  boolean that when set True (default) assumes a client
       has already been pushed to dask workers with register_plugin.   In that
       mode it will try to fetch that client from the worker with a key
       defined by the worker_data_key argument.   When False the first
       time the function is called a client is created but subsequent
       calls fetch the client cached in memory.
    :param session:   boto3 Session object that should be used to
       instiate a client.  This should only be used for initializing
       a client in serial mode.  It  will be silently ignored if
       parallel is True.  Default is None which causes a default
       Session object to be created for the cached serial client.
       Pass a valid value if need to use an alternative.
    :param session_config:  boto3 Config object to specify alternative
       configurations to default.   Use this only if you know what you are doing.
       It is used only for serial mode and will be silently ignored if used
       with parallel set True.
    :param worker_data_key:  string key used only when parallel is set True.
       This parameter defines the key used to access the appropriate
       instance of s3 client on each worker.   Multiple keys can be used to
       allow using clients with different configurations for different access
       credentials.   There are currently three distinct plugin implementations
       with different default key values.

       1.  EarthscopeS3Worker uses the key "earthscope_s3client" by default.
       2.  AnonymousS3Worker uses the key "anonymous_s3worker" by default
       3.  StockS3Worker uses the key "stock_s3worker" as default.

       Those keys, however, are not frozen.   When any of the worker plugins
       are instatiated you can set the value for that key with the
       common argument "key=".   If you do, the driver code will need to
       change worker_data_key appropriately as well.
    """
    if parallel:
        try:
            worker = get_worker()
        except Exception as e:
            raise ValueError(
                "fetch_s3_client: this function must be "
                "executed within a Dask worker context so that get_worker() succeeds and an "
                "s3 client is available via a worker plugin."
            ) from e
        try:
            s3_client = worker.data[worker_data_key]

        except KeyError as e:
            message = "fetch_s3_client:  dask worker has no S3 plugin registered with name={}\n".format(
                worker_data_key
            )
            message += "Register S3Worker before submitting tasks to the dask cluster"
            raise ValueError(message) from e
    else:
        s3_client = _serial_s3_client(session, session_config)

    return s3_client


def _create_s3_client(session=None, session_config=None):
    """
    Internal function used to instatiatge a serial client from a
    boto3 Session and Config object.  It a pure convenciece function
    to reduce repetitous code.
    """
    if session is None:
        session = boto3.Session()
    if session_config is None:
        session_config = Config(
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        )
    return session.client("s3", config=session_config)


@lru_cache(maxsize=1)
def _serial_s3_client(session=None, session_config=None):
    """
    Thin wrapper used in combination with fetch_s3_client to
    efficiently create an s3 client.  It is a necessary evil to
    exploit the chaching method using the lru_cache decorator.
    """
    return _create_s3_client(session, session_config)


# Keep the public cache controls while caching only serial clients.  Worker
# lookups must reflect the current worker and its current plugin registration.
fetch_s3_client.cache_clear = _serial_s3_client.cache_clear
fetch_s3_client.cache_info = _serial_s3_client.cache_info


_earthscope_grant_lock = Lock()
# Keep the latest rotated credentials for the active environment identity.
# Never share this state with the scheduler or workers.
_earthscope_env_identity = None
_earthscope_env_tokens = None


def _environment_aws_grant(profile, refresh, access):
    global _earthscope_env_identity, _earthscope_env_tokens
    identity = (profile, refresh, access)
    if identity != _earthscope_env_identity:
        _earthscope_env_identity = identity
        _earthscope_env_tokens = Tokens(refresh_token=refresh, access_token=access)
    tokens = _earthscope_env_tokens

    # Keep SDK token writes separate from any login profile on the driver.
    with TemporaryDirectory(prefix="mspass-earthscope-driver-") as temp:
        profile_dir = Path(temp)
        tokens_file = profile_dir / "tokens.json"
        settings = SdkSettings.model_construct(
            profile_name=profile,
            oauth2=AuthFlowSettings(
                refresh_token=tokens.refresh_token,
                access_token=tokens.access_token,
            ),
        ).model_copy(update={"profile_dir": profile_dir, "tokens_file": tokens_file})
        try:
            return _request_aws_grant(settings)
        finally:
            if tokens_file.is_file():
                _earthscope_env_tokens = Tokens.model_validate_json(
                    tokens_file.read_bytes()
                )


def _request_aws_grant(settings):
    client = EarthScopeClient(settings=settings)
    try:
        return client.user.get_aws_credentials(
            role="s3-miniseed", force=True
        ).boto_metadata
    finally:
        client.close()


class EarthscopeS3Worker(WorkerPlugin):
    """Create an S3 client per worker using a temporary AWS grant.

    The driver acquires the grant through the EarthScope SDK. Dask sends
    only the AWS grant and its expiration to workers, so workers never
    compete to rotate OAuth tokens. Register only with a trusted cluster.

    This grant does not renew automatically. Between batches, before
    expires_at, create a new plugin on the driver and register it with the
    same plugin name and worker key. The driver reuses rotated environment
    tokens while the same environment identity is active. Supply current
    tokens when restarting the driver. A login profile lets the SDK load
    and save rotated tokens on the driver.
    """

    def __init__(self, key="earthscope_s3client", profile_name=None):
        self.worker_key = key
        self.s3_client = None
        self._cleanup = None

        with _earthscope_grant_lock:
            refresh = os.environ.get("ES_OAUTH2__REFRESH_TOKEN", "").strip()
            if refresh:
                metadata = _environment_aws_grant(
                    profile_name or os.environ.get("ES_PROFILE") or "default",
                    refresh,
                    os.environ.get("ES_OAUTH2__ACCESS_TOKEN", "").strip() or None,
                )
            else:
                settings = (
                    SdkSettings(profile_name=profile_name)
                    if profile_name is not None
                    else SdkSettings()
                )
                token = settings.oauth2.refresh_token
                if not token or not token.get_secret_value().strip():
                    raise RuntimeError(
                        "No EarthScope refresh token found. Set ES_OAUTH2__REFRESH_TOKEN "
                        "or run es login before registering EarthscopeS3Worker with Dask."
                    )

                metadata = _request_aws_grant(settings)

        self._aws_credentials = {
            "aws_access_key_id": metadata["access_key"],
            "aws_secret_access_key": metadata["secret_key"],
            "aws_session_token": metadata["token"],
        }
        self.expires_at = datetime.fromisoformat(
            metadata["expiry_time"].replace("Z", "+00:00")
        )
        self._check_expiration()

    def _check_expiration(self, **kwargs):
        if datetime.now(timezone.utc) >= self.expires_at:
            raise RuntimeError(
                "EarthScope AWS credentials expired. Create a new EarthscopeS3Worker "
                "on the driver and re-register it before submitting more work."
            )

    def setup(self, worker):
        self._check_expiration()
        with ExitStack() as cleanup:
            session = boto3.Session(**self._aws_credentials)
            s3_client = _create_s3_client(session=session)
            cleanup.callback(s3_client.close)
            s3_client.meta.events.register("before-sign.s3", self._check_expiration)
            worker.data[self.worker_key] = s3_client
            self.s3_client = s3_client
            self._cleanup = cleanup.pop_all()

    def teardown(self, worker):
        if (
            self.s3_client is not None
            and worker.data.get(self.worker_key) is self.s3_client
        ):
            worker.data.pop(self.worker_key, None)
        cleanup = self._cleanup
        self._cleanup = None
        self.s3_client = None
        if cleanup is not None:
            cleanup.close()


class AnonymousS3Worker(WorkerPlugin):
    """
    Dask worker plugin to create a worker resident client on each dask worker.
    This instance works only for anonymous access.

    An S3 client requires significant time to construct for a variety of reasons.
    It is known to be a really serious bottleneck if s3 clients are instantiated
    inside a parallel workflow to access s3.   This class can be used to
    create what is called a worker plugin for dask.   The standard use in a
    python script is:
    ```
        dask_client = mspass_client.get_scheduler()
        s3plugin = AnonymousS3Worker()
        dask_client.register_plugin(s3plugin)
    ```
    That creates and loads a memory resident s3 client in each worker's memory space.
    Processing functions that need access to s3 should then use the function
    `fetch_s3_client` to get a reference to the memory resident s3 client.
    That produces near zero overhead in a worker process particularly compared to
    the time needed to instantiate a new instance of an s3 client.

    Note the default key the fetch_s3_client function needs to use
    this client is "anonymous_s3client". It can be changed if desired but
    you will need to change calls to fetch_s3_client appropriately if you do.
    """

    def __init__(self, key="anonymous_s3worker", region="us-east-2"):
        self.worker_key = key
        self.region = region
        self.s3_client = None

    def setup(self, worker):
        """
        Secondary constructor.

        Like all plugins this required method sets up the actual
        process.  This one instantiates an open data s3 access client
        which is trivial compared to any other s3 client.
        """
        s3_client = boto3.client(
            "s3", region_name=self.region, config=Config(signature_version=UNSIGNED)
        )

        try:
            worker.data[self.worker_key] = s3_client
        except Exception:
            s3_client.close()
            raise
        self.s3_client = s3_client

    def teardown(self, worker):
        """
        This method acts like a destructor for the class.
        It is nontrivial as it has to close up any active AWS connections
        and clear the worker data area where the plugin was loaded.
        """
        s3_client = self.s3_client
        self.s3_client = None
        if s3_client is not None:
            if worker.data.get(self.worker_key) is s3_client:
                worker.data.pop(self.worker_key, None)
            s3_client.close()


class StockS3Worker(WorkerPlugin):
    """
    Dask worker plugin to create a worker resident client on each dask worker.
    This instance should be used for conventional AWS login accounts where
    the user has already valid credentials cached in their run environment.

    An S3 client requires significant time to construct for a variety of reasons.
    It is known to be a really serious bottleneck if s3 clients are instantiated
    inside a parallel workflow to access s3.   This class can be used to
    create what is called a worker plugin for dask.   The standard use in a
    python script is:
    ```
        dask_client = mspass_client.get_scheduler()
        s3plugin = StockS3Worker()
        dask_client.register_plugin(s3plugin)
    ```
    That creates and loads a memory resident s3 client in each worker's memory space.
    Processing functions that need access to s3 should then use the function
    `fetch_s3_client` to get a reference to the memory resident s3 client.
    That produces near zero overhead in a worker process particularly compared to
    the time needed to instantiate a new instance of an s3 client.

    Note the default key the fetch_s3_client function needs to use
    this client is "stock_s3client".  It can be changed if desired but
    you will need to change calls to fetch_s3_client appropriately if you do.

    WARNING:   this plugin is not as well tested as the other plugins in
    this module.
    """

    def __init__(self, key="stock_s3worker", region="us-east-2"):
        self.worker_key = key
        self.region = region
        self.s3_client = None

    def setup(self, worker):
        # this simple construct assumes credentials are set using
        # the default AWS credentials chain.  In that case the
        # access keys are cached and this should work according to Gemini
        s3_client = boto3.client(
            "s3",
            region_name=self.region,
        )

        try:
            worker.data[self.worker_key] = s3_client
        except Exception:
            s3_client.close()
            raise
        self.s3_client = s3_client

    def teardown(self, worker):
        s3_client = self.s3_client
        self.s3_client = None
        if s3_client is not None:
            if worker.data.get(self.worker_key) is s3_client:
                worker.data.pop(self.worker_key, None)
            s3_client.close()
