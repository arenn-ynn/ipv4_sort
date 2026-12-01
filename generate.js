const fs = require("node:fs");
const { once } = require("node:events");
const stream = fs.createWriteStream("IPv4.txt");

function toIPv4(n)
{
    return (n >>> 24) + "." + ((n >>> 16) & 255) + "." + ((n >>> 8) & 255) + "." + (n & 255);
}

function* generate()
{
    const seed = (Math.random() * 2 ** 32) >>> 0;

    for (let i = 0; i < 2 ** 32; i++)
    {
        let x = (i + seed) >>> 0;

        x ^= x >>> 16;
        x = Math.imul(x, 0x7feb352d);
        x ^= x >>> 15;
        x = Math.imul(x, 0x846ca68b);
        x ^= x >>> 16;

        yield x >>> 0;
    }
}

const seq = generate();

async function main()
{
    const seq = generate();

    for (const n of seq)
    {
        if (!stream.write(toIPv4(n) + "\n"))
        {
            await once(stream, "drain");
        }
    }

    stream.end();
    await once(stream, "finish");
}

main().catch(console.error);