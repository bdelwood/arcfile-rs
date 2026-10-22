function tests = test_readarc_rs
    tests = functiontests(localfunctions);
end

function setupOnce(testCase)
    old_path = path;
    addpath(fileparts(fileparts(mfilename('fullpath'))));
    testCase.addTeardown(@path, old_path);
    testCase.TestData.dir = tempname;
    mkdir(testCase.TestData.dir);
    testCase.addTeardown(@() rmdir(testCase.TestData.dir, 's'));
    testCase.TestData.path = fullfile(testCase.TestData.dir, 'fixture.dat');

    % Minimal archive: implicit frame board only (record = 1, 2, 3).
    fid = fopen(testCase.TestData.path, 'wb', 'ieee-le');
    cleanup = onCleanup(@() fclose(fid));
    fwrite(fid, [12 0 49 23 1 1], 'uint32'); % 41-byte frames, 35-byte header/map
    fwrite(fid, [1 5], 'uint16');
    fwrite(fid, 'array', 'uint8');
    fwrite(fid, 0, 'uint16');
    for record = 1:3
        fwrite(fid, [41 2 0], 'uint32');
        fwrite(fid, 0, 'uint8');
        fwrite(fid, [0 record 0 0 0 0 0], 'uint32');
    end
    clear cleanup
    gzip(testCase.TestData.path);
end

function teardown(testCase)
    testCase.verifyFalse(mislocked('readarc_rs'), 'A loader leaked native state.');
end

function testLoadAndStreamOperations(testCase)
    file = testCase.TestData.path;
    filters = {'array.frame.record'};
    expected = readarc_rs(file, [], [], filters);
    testCase.verifyEqual(expected.array.frame.record, uint32([1; 2; 3]));
    testCase.verifyEqual(readarc_rs(file, [], [], filters, 'load'), expected);

    h = readarc_rs(file, [], [], filters, 'open');
    cleanup = onCleanup(@() readarc_rs(h, 'close'));
    [first, status, nframes] = readarc_rs(h, 1, 'poll');
    testCase.verifyEqual(status, 'more');
    testCase.verifyEqual(nframes, uint64(1));
    testCase.verifyEqual(readarc_rs(file, [], [], filters), expected);
    [last, status, nframes] = readarc_rs(h, 10, 'poll');
    testCase.verifyEqual(status, 'finished');
    testCase.verifyEqual(nframes, uint64(2));
    testCase.verifyEqual([first.array.frame.record; last.array.frame.record], ...
        expected.array.frame.record);

    % Reopen ignores new filter slot and preserves the handle's original filters.
    testCase.verifyEqual(readarc_rs(file, [], [], {'missing'}, 'open', h, true), h);
    [followed, status] = readarc_rs(h, 10, 'poll');
    testCase.verifyEqual(followed, expected);
    testCase.verifyEqual(status, 'pending');
    clear cleanup

    % Operation names in the 4th (filter) slot are treated as filters, not ops.
    for op = {'load', 'open', 'poll', 'close'}
        testCase.verifyTrue(isempty(readarc_rs(file, [], [], op{1})));
    end
    testCase.verifyError(@() readarc_rs(file, [], [], {}, 'invalid'), 'readarc:operation');
end

function testParallelPoll(testCase)
    files = {testCase.TestData.path, [testCase.TestData.path '.gz']};
    h = readarc_rs(files, [], [], {'array.frame.record'}, 'open');
    cleanup = onCleanup(@() readarc_rs(h, 'close'));
    records = {uint32([]), uint32([])};
    file_finished = false(1, 2);
    finished = false;
    for attempt = 1:10000
        [batch, status, nframes, source] = readarc_rs(h, 2, 'poll');
        testCase.verifyLessThanOrEqual(nframes, uint64(2));
        if strcmp(status, 'finished')
            testCase.verifyEqual(source, uint64(0));
            finished = true;
            break
        elseif strcmp(status, 'pending')
            pause(0.001);
            continue
        end
        index = double(source);
        if nframes > 0
            records{index} = [records{index}; batch.array.frame.record];
        end
        if strcmp(status, 'file_finished')
            file_finished(index) = true;
        end
    end
    testCase.verifyTrue(finished);
    testCase.verifyEqual(file_finished, [true true]);
    testCase.verifyEqual(records, {uint32([1; 2; 3]), uint32([1; 2; 3])});
    clear cleanup
end

function testLifecycleAndErrors(testCase)
    file = testCase.TestData.path;
    a = readarc_rs(file, [], [], {}, 'open');
    cleanup_a = onCleanup(@() readarc_rs(a, 'close'));
    b = readarc_rs(file, [], [], {}, 'open');
    cleanup_b = onCleanup(@() readarc_rs(b, 'close'));

    testCase.verifyError(@() isempty(readarc_rs(a, 0, 'poll')), 'readarc:reader_limit');
    testCase.verifyError(@() readarc_rs(a, 1, 'poll'), 'readarc:reader_output');
    testCase.verifyError(@() readarc_rs(1, 'close'), 'readarc:reader_handle');
    testCase.verifyError(@() isempty(readarc_rs(1, 1, 'poll')), 'readarc:reader_handle');

    first = readarc_rs(a, 1, 'poll');
    testCase.verifyEqual(readarc_rs(b, 1, 'poll'), first);
    missing = fullfile(testCase.TestData.dir, 'missing.dat');
    testCase.verifyError(@() isempty(readarc_rs(missing, [], [], {}, 'open', a, false)), ...
        'readarc:reader_open');
    testCase.verifyEqual(readarc_rs(a, 1, 'poll').array.frame.record, uint32(2));

    % Closing one handle keeps MEX locked until last closes; double-close errors safely.
    clear cleanup_a
    testCase.verifyTrue(mislocked('readarc_rs'));
    testCase.verifyError(@() readarc_rs(a, 'close'), 'readarc:reader_handle');
    testCase.verifyError(@() isempty(readarc_rs(a, 1, 'poll')), 'readarc:reader_handle');
    testCase.verifyTrue(mislocked('readarc_rs'));
    clear cleanup_b
    testCase.verifyFalse(mislocked('readarc_rs'));
end

function testGrowingPartFile(testCase)
    fid = fopen([testCase.TestData.path '.gz'], 'rb');
    bytes = fread(fid, Inf, '*uint8');
    fclose(fid);
    target = fullfile(testCase.TestData.dir, 'growing.dat.gz.part');
    appendBytes(target, [], 'wb');

    h = readarc_rs(target, [], [], {'array.frame.record'}, 'open', true);
    cleanup = onCleanup(@() readarc_rs(h, 'close'));
    [d0, status, n0] = readarc_rs(h, 10, 'poll');
    testCase.verifyTrue(isempty(d0));
    testCase.verifyEqual(status, 'pending');
    testCase.verifyEqual(n0, uint64(0));

    split = floor(numel(bytes) / 2);
    appendBytes(target, bytes(1:split), 'ab');
    [first, status, n1] = readarc_rs(h, 10, 'poll');
    testCase.verifyEqual(status, 'pending');
    appendBytes(target, bytes(split + 1:end), 'ab');
    [last, status, n2] = readarc_rs(h, 10, 'poll');
    testCase.verifyEqual(status, 'finished');
    testCase.verifyEqual(n1 + n2, uint64(3));
    parts = {};
    if n1 > 0
        parts{end + 1} = first.array.frame.record;
    end
    if n2 > 0
        parts{end + 1} = last.array.frame.record;
    end
    testCase.verifyEqual(vertcat(parts{:}), uint32([1; 2; 3]));
    clear cleanup
end

function appendBytes(file, bytes, mode)
    fid = fopen(file, mode);
    cleanup = onCleanup(@() fclose(fid));
    fwrite(fid, bytes, 'uint8');
end
