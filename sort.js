const fs = require("node:fs");
const readline = require("node:readline");
const { pipeline } = require("node:stream/promises");
const path = require("node:path");

const CHUNK_SIZE = 25000000;
const INPUT = "IPv4.txt";
const OUTPUT = "sortedIPv4.txt";

function toNumber(ip)
{
    const [a, b, c, d] = ip.split(".").map(Number);

    return (a | (b << 8) | (c << 16) | (d << 24)) >>> 0;
}

function toIPv4(n)
{
    return (n & 255) + "." + ((n >>> 8) & 255) + "." + ((n >>> 16) & 255) + "." + (n >>> 24);
}

function readLines(file)
{
    return readline.createInterface({
        input: fs.createReadStream(file, {
            highWaterMark: 64 * 1024
        }),
        crlfDelay: Infinity
    });
}

async function saveChunk(chunk, length, file)
{
    const sorted = chunk.subarray(0, length);

    sorted.sort();

    await pipeline(
        (function* ()
        {
            for (const n of sorted)
            {
                yield toIPv4(n) + "\n";
            }
        })(),
        fs.createWriteStream(file)
    );
}

async function createChunks(directory)
{
    const reader = readLines(INPUT);
    const chunk = new Uint32Array(CHUNK_SIZE);

    const files = [];

    let count = 0;
    let index = 0;

    for await (const line of reader)
    {
        chunk[count++] = toNumber(line);

        if (count === CHUNK_SIZE)
        {
            const file = path.join(directory, `chunk${index++}.txt`);

            await saveChunk(chunk, count, file);

            files.push(file);
            count = 0;
        }
    }

    if (count > 0)
    {
        const file = path.join(directory, `chunk${index++}.txt`);

        await saveChunk(chunk, count, file);

        files.push(file);
    }

    return files;
}

async function* mergeValues(file1, file2)
{
    const reader1 = readLines(file1);
    const reader2 = readLines(file2);

    const iterator1 = reader1[Symbol.asyncIterator]();
    const iterator2 = reader2[Symbol.asyncIterator]();

    let a = await iterator1.next();
    let b = await iterator2.next();

    while (!a.done || !b.done)
    {
        if (b.done || (!a.done && toNumber(a.value) <= toNumber(b.value)))
        {
            yield a.value + "\n";
            a = await iterator1.next();
        }
        else
        {
            yield b.value + "\n";
            b = await iterator2.next();
        }
    }
}

async function merge(file1, file2, output)
{
    await pipeline(
        mergeValues(file1, file2),
        fs.createWriteStream(output)
    );

    await fs.promises.unlink(file1);
    await fs.promises.unlink(file2);
}

async function main()
{
    const directory = await fs.promises.mkdtemp("ipv4-sort-");

    let files = await createChunks(directory);
    let round = 0;

    while (files.length > 1)
    {
        const next = [];

        for (let i = 0; i < files.length; i += 2)
        {
            if (i + 1 === files.length)
            {
                next.push(files[i]);
                continue;
            }

            const output = path.join(directory, `merge${round}-${i}.txt`);

            await merge(files[i], files[i + 1], output);

            next.push(output);
        }

        files = next;
        round++;
    }

    if (files.length === 1)
    {
        await fs.promises.rename(files[0], OUTPUT);
    }
    else
    {
        await fs.promises.writeFile(OUTPUT, "");
    }

    await fs.promises.rmdir(directory);

    console.log("Sorting completed.");
}

main().catch(console.error);